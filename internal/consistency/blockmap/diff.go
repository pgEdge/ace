// ///////////////////////////////////////////////////////////////////////////
//
// # ACE - Active Consistency Engine
//
// Copyright (C) 2023 - 2026, pgEdge (https://www.pgedge.com/)
//
// This software is released under the PostgreSQL License:
// https://opensource.org/license/postgresql
//
// ///////////////////////////////////////////////////////////////////////////

package blockmap

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/pgedge/ace/db/queries"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/logger"
)

// maxFilterBlocks is the largest number of differing blocks that table-diff
// compares one by one. With more of them it compares the whole table.
const maxFilterBlocks = 1000

// ErrNoBlockList means that a node has no usable block list of the table,
// so table-diff compares the whole table.
var ErrNoBlockList = errors.New("no usable block list")

// narrowConns is the largest number of connections that the work with the
// block lists of table-diff uses on a node at the same time: one of its
// pool and one replication connection.
const narrowConns = 2

// Narrow makes the block lists of the table of the task fresh on every node,
// compares them, and returns a filter for table-diff that keeps only the
// rows of the blocks that differ. The filter is "FALSE" when all blocks are
// equal. The filter can have no rows on a node: the rows of the blocks are
// missing there. An error means that table-diff must compare the whole table; it wraps
// ErrNoBlockList when the table has no usable block list.
func (t *Task) Narrow() (string, error) {
	t.command = "table-diff"
	t.poolSize = 1
	t.SlotSkippedNodes = nil
	nodes, err := t.loadNodes(func(states []*nodeState) error {
		return t.claimTable(states, t.QualifiedTableName, true, false)
	})
	if err != nil {
		return "", narrowLoadError(err)
	}
	defer closePools(nodes)
	if err := t.checkConnLimit(nodes); err != nil {
		return "", err
	}
	schema, table, err := splitTableName(t.QualifiedTableName)
	if err != nil {
		return "", err
	}
	q := schema + "." + table
	buildID, err := t.checkBlockLists(nodes, q)
	if err != nil {
		return "", err
	}
	if err := t.freshOnNodes(nodes, q); err != nil {
		return "", err
	}
	filter, err := t.differenceFilter(nodes, q)
	if err != nil {
		return "", err
	}
	// A build in the meantime gives blocks with the same numbers and other
	// bounds, so the hashes and the bounds must come from one build.
	if err := t.sameBuild(nodes, q, buildID); err != nil {
		return "", err
	}
	if err := t.sameShape(nodes, q); err != nil {
		return "", err
	}
	return filter, nil
}

// sameShape returns ErrStaleBlockList if table q changed on a node since
// the nodes were loaded. A change of a column type rewrites the rows
// without a change in the slot, so the hashes do not show it.
func (t *Task) sameShape(nodes []*node, q string) error {
	for _, n := range nodes {
		now := *n.tables[q]
		shape, err := queries.GetTableShape(t.Ctx, n.pool, now.schema, now.table)
		if err != nil {
			return fmt.Errorf("%w: node %s: %v", ErrNoBlockList, n.name, err)
		}
		now.shapes = map[string]queries.TableShape{n.name: shape}
		if err := checkHashVersion(t.Ctx, n.pool, n.name, &now); err != nil {
			return err
		}
	}
	return nil
}

// checkConnLimit returns ErrNoBlockList if a strict limit of connections of
// a node, from MaxConnections or from ace.yaml, is below narrowConns.
func (t *Task) checkConnLimit(nodes []*node) error {
	cfg := config.Get()
	for _, n := range nodes {
		limit, set := t.MaxConnections, t.MaxConnections > 0
		if !set {
			limit, set = cfg.ConnectionsFor(t.ClusterName, n.name)
		}
		if set && limit < narrowConns {
			return fmt.Errorf("%w: the limit of %d connections on node %s is below the %d that the block lists need",
				ErrNoBlockList, limit, n.name, narrowConns)
		}
	}
	return nil
}

// narrowLoadError returns the error for table-diff when the nodes or their
// block lists cannot be loaded. A stale block list and a busy table keep
// their errors; any other error means that the table has no usable block
// list.
func narrowLoadError(err error) error {
	if errors.Is(err, ErrStaleBlockList) || errors.Is(err, utils.ErrTableBusy) {
		return err
	}
	return fmt.Errorf("%w: %v", ErrNoBlockList, err)
}

// checkBlockLists checks that every node has a block list of table q, all
// from one build, and that not too many of its blocks are dirty. It returns
// the id of the build.
func (t *Task) checkBlockLists(nodes []*node, q string) (string, error) {
	var buildID string
	for _, n := range nodes {
		info := n.tables[q]
		if info == nil {
			return "", fmt.Errorf("%w: node %s has no block list of %s", ErrNoBlockList, n.name, q)
		}
		id, err := t.buildID(n, info)
		if err != nil {
			return "", err
		}
		if buildID == "" {
			buildID = id
		} else if id != buildID {
			return "", fmt.Errorf("%w: the block lists of %s on the nodes come from different builds; run blockmap build again", ErrNoBlockList, q)
		}
		if err := t.checkDirtyShare(n, info); err != nil {
			return "", err
		}
	}
	return buildID, nil
}

// sameBuild returns an error if the block list of table q on a node no
// longer comes from the build buildID.
func (t *Task) sameBuild(nodes []*node, q, buildID string) error {
	for _, n := range nodes {
		id, err := t.buildID(n, n.tables[q])
		if err != nil {
			return err
		}
		if id != buildID {
			return fmt.Errorf("%w: blockmap build of %s ran on node %s during the comparison", ErrNoBlockList, q, n.name)
		}
	}
	return nil
}

// buildID returns the build id of the block list of the table on node n.
func (t *Task) buildID(n *node, info *tableInfo) (string, error) {
	var id string
	err := n.pool.QueryRow(t.Ctx, buildIDSQL(), info.schema, info.table).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("%w: node %s has no block list of %s.%s",
			ErrNoBlockList, n.name, info.schema, info.table)
	}
	if err != nil {
		return "", fmt.Errorf("%w: node %s: %v", ErrNoBlockList, n.name, err)
	}
	return id, nil
}

// freshOnNodes makes the block list of table q fresh on every node.
func (t *Task) freshOnNodes(nodes []*node, q string) error {
	for _, n := range nodes {
		if err := t.freshOnNode(n, n.tables[q]); err != nil {
			return fmt.Errorf("node %s: %w", n.name, err)
		}
	}
	return nil
}

// freshOnNode makes the block list of the table fresh on node n: it marks
// the changes in the slot, checks the share of dirty blocks, and hashes the
// dirty blocks of the table again. A block that another session hashes at
// the same time stays dirty, and the comparison takes its rows.
func (t *Task) freshOnNode(n *node, info *tableInfo) error {
	if err := t.markIfFree(n); err != nil {
		return err
	}
	if err := t.checkDirtyShare(n, info); err != nil {
		return err
	}
	_, _, _, err := rehashDirty(t.Ctx, n.pool, info, n.name, -1, 0)
	return err
}

// markIfFree reads the slot of blockmap on node n up to now, so that every
// change before now marks its block. When another process, such as
// blockmap listen or blockmap build, reads the slot, it does not wait for
// that process: the comparison uses the marks made so far, a change that is
// not marked yet is found by a later comparison, and the node is added to
// SlotSkippedNodes.
func (t *Task) markIfFree(n *node) error {
	pid, err := queries.GetActiveSlotPID(t.Ctx, n.pool, n.slot)
	if err != nil {
		return err
	}
	if pid == nil {
		if err := t.stream(t.Ctx, n, false); !errors.Is(err, ErrSlotBusy) {
			return err
		}
	}
	pos, err := slotPosition(t.Ctx, n.pool, n.slot)
	if err != nil {
		return err
	}
	logger.Warn("node %s: another process reads slot %s; the comparison uses only the changes marked up to %s "+
		"and can miss later changes", n.name, n.slot, pos)
	t.SlotSkippedNodes = append(t.SlotSkippedNodes, n.name)
	return nil
}

// differenceFilter compares the block lists of table q and returns the
// filter of the blocks that differ, or "FALSE" when none differs.
func (t *Task) differenceFilter(nodes []*node, q string) (string, error) {
	differ, err := t.differentBlocks(nodes, q)
	if err != nil {
		return "", err
	}
	logger.Info("blockmap: %d blocks of %s differ", len(differ), q)
	if len(differ) == 0 {
		return "FALSE", nil
	}
	if len(differ) > maxFilterBlocks {
		return "", fmt.Errorf("%d blocks of %s differ, more than %d", len(differ), q, maxFilterBlocks)
	}
	return rangeFilter(t.Ctx, nodes[0], nodes[0].tables[q], differ)
}

// differentBlocks reads the hashes of the blocks of table q on every node in
// block order and returns the blocks whose hash is not the same on all
// nodes, or that are dirty on a node. A block can become dirty again after
// the block list was made fresh; its hash then may not show the change.
func (t *Task) differentBlocks(nodes []*node, q string) ([]int64, error) {
	info := nodes[0].tables[q]
	lists := make([]map[int64][]byte, len(nodes))
	dirty := map[int64]bool{}
	var ids []int64
	for i, n := range nodes {
		list, order, err := t.readBlockHashes(n, info, q, dirty)
		if err != nil {
			return nil, err
		}
		if i == 0 {
			ids = order
		}
		lists[i] = list
		if len(list) != len(lists[0]) {
			return nil, fmt.Errorf("%w: node %s has %d blocks of %s and node %s has %d",
				ErrNoBlockList, n.name, len(list), q, nodes[0].name, len(lists[0]))
		}
	}
	return blocksThatDiffer(ids, lists, dirty), nil
}

// readBlockHashes returns the hash of each block of the table on node n,
// and the block ids in block order. It adds the dirty blocks to dirty, and
// returns an error if more than MaxDirtyPct of the blocks are dirty in this
// read.
func (t *Task) readBlockHashes(n *node, info *tableInfo, q string, dirty map[int64]bool) (map[int64][]byte, []int64, error) {
	rows, err := n.pool.Query(t.Ctx, blockHashesSQL(info))
	if err != nil {
		return nil, nil, fmt.Errorf("node %s: failed to read the blocks of %s: %w", n.name, q, err)
	}
	defer rows.Close()
	list := map[int64][]byte{}
	var ids []int64
	nDirty := 0
	for rows.Next() {
		var id int64
		var h []byte
		var isDirty bool
		if err := rows.Scan(&id, &h, &isDirty); err != nil {
			return nil, nil, err
		}
		list[id] = h
		if isDirty {
			dirty[id] = true
			nDirty++
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	if tooDirty(nDirty, len(ids), t.MaxDirtyPct) {
		return nil, nil, fmt.Errorf("%d of %d blocks of %s are dirty on node %s, more than %.0f%%",
			nDirty, len(ids), q, n.name, t.MaxDirtyPct)
	}
	return list, ids, nil
}

// checkDirtyShare returns an error if more than MaxDirtyPct of the blocks
// of the table are dirty on node n.
func (t *Task) checkDirtyShare(n *node, info *tableInfo) error {
	var dirty, total int64
	if err := n.pool.QueryRow(t.Ctx, dirtyShareSQL(info), info.schema, info.table).Scan(&dirty, &total); err != nil {
		return err
	}
	if tooDirty(int(dirty), int(total), t.MaxDirtyPct) {
		return fmt.Errorf("%d of %d blocks of %s.%s are dirty on node %s, more than %.0f%%",
			dirty, total, info.schema, info.table, n.name, t.MaxDirtyPct)
	}
	return nil
}

// tooDirty reports whether more than maxPct percent of total blocks are
// dirty.
func tooDirty(dirty, total int, maxPct float64) bool {
	return total > 0 && float64(dirty)*100 > maxPct*float64(total)
}

// blocksThatDiffer returns the blocks of ids that are dirty or whose hash
// is not the same in all lists.
func blocksThatDiffer(ids []int64, lists []map[int64][]byte, dirty map[int64]bool) []int64 {
	var differ []int64
	for _, id := range ids {
		if dirty[id] {
			differ = append(differ, id)
			continue
		}
		for i := 1; i < len(lists); i++ {
			if !bytes.Equal(lists[0][id], lists[i][id]) {
				differ = append(differ, id)
				break
			}
		}
	}
	return differ
}

// rangeFilter returns a WHERE expression on the table that keeps the rows of
// the blocks ids. The bounds are SQL literals with the cast types of the
// key.
func rangeFilter(ctx context.Context, n *node, info *tableInfo, ids []int64) (string, error) {
	blocks, err := readBlockBounds(ctx, n, info, ids)
	if err != nil {
		return "", err
	}
	lhs := keyTuple(info.key)
	cast := info.keyCastTypes(n.name)
	var ranges []string
	for _, b := range blocks {
		cond := rangeCondition(lhs, cast, b)
		if cond == "" {
			return "TRUE", nil
		}
		ranges = append(ranges, cond)
	}
	return strings.Join(ranges, " OR "), nil
}

// readBlockBounds returns the bounds of the blocks ids on node n.
func readBlockBounds(ctx context.Context, n *node, info *tableInfo, ids []int64) ([]blockRange, error) {
	nk := len(info.key)
	rows, err := n.pool.Query(ctx, blockBoundsSQL(info), ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var blocks []blockRange
	for rows.Next() {
		vals := make([]*string, 2*nk)
		dest := make([]any, len(vals))
		for i := range vals {
			dest[i] = &vals[i]
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		blocks = append(blocks, blockRange{start: boundOf(vals[:nk]), end: boundOf(vals[nk:])})
	}
	return blocks, rows.Err()
}

// keyTuple returns the quoted key columns as a row: "(k1, k2)".
func keyTuple(key []string) string {
	cols := make([]string, len(key))
	for i, k := range key {
		cols[i] = pgx.Identifier{k}.Sanitize()
	}
	return "(" + strings.Join(cols, ", ") + ")"
}

// rangeCondition returns the condition on the key row lhs for the rows of
// block b, or "" when the block has no bounds.
func rangeCondition(lhs string, cast []string, b blockRange) string {
	var conds []string
	if b.start != nil {
		conds = append(conds, lhs+" >= "+keyLiteral(b.start, cast))
	}
	if b.end != nil {
		conds = append(conds, lhs+" < "+keyLiteral(b.end, cast))
	}
	if len(conds) == 0 {
		return ""
	}
	return "(" + strings.Join(conds, " AND ") + ")"
}

// keyLiteral returns the key vals as a row of SQL literals with the cast
// types cast.
func keyLiteral(vals, cast []string) string {
	parts := make([]string, len(vals))
	for i, v := range vals {
		parts[i] = "'" + strings.ReplaceAll(v, "'", "''") + "'::" + cast[i]
	}
	return "(" + strings.Join(parts, ", ") + ")"
}
