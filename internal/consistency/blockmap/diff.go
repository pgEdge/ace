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
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/logger"
)

// maxFilterBlocks is the largest number of differing blocks that table-diff
// compares one by one. With more of them it compares the whole table.
const maxFilterBlocks = 1000

// ErrNoBlockList means that no selected node has a block list of the table,
// so table-diff compares the whole table.
var ErrNoBlockList = errors.New("no block list")

// narrowConns is the largest number of connections that the work with the
// block lists of table-diff uses on a node at the same time: one session
// of its pool and one replication connection while it reads the slot, or
// the old and the new session while its claim changes.
const narrowConns = 2

// Narrow makes the block lists of the table of the task fresh on every node,
// compares them, and returns a filter for table-diff that keeps only the
// rows of the blocks that differ. The filter is "FALSE" when all blocks are
// equal. The filter can have no rows on a node: the rows of the blocks are
// missing there. An error that wraps ErrNotOnAllNodes means that the table
// does not have block lists of one build on every node, and one that wraps
// utils.ErrTableBusy means that another blockmap command is in the way. An
// error that wraps ErrNoBlockList means that no node has a block list of
// the table. Any other error means that the block lists cannot be used. A
// node without blockmap counts as a node without a block list of the
// table. Narrow checks the block lists of the table on the nodes before it
// reads any block list, so an error with a block list of another table
// cannot hide a block list of the table on some nodes only.
func (t *Task) Narrow() (string, error) {
	t.command = "table-diff"
	t.poolSize = 1
	t.SlotSkippedNodes = nil
	schema, table, err := splitTableName(t.QualifiedTableName)
	if err != nil {
		return "", err
	}
	q := schema + "." + table
	var limitErr error
	var gen time.Time
	nodes, err := t.loadNodes(func(states []*nodeState) error {
		if err := t.checkConflicts(states, t.QualifiedTableName); err != nil {
			return err
		}
		// A change of the claim opens one more session on a node, so
		// under a limit below narrowConns the command does not add s. It
		// then only checks the block lists and does not use them.
		if limitErr = t.checkConnLimit(states); limitErr == nil {
			if err := t.takeStreamWhereFree(states); err != nil {
				return err
			}
		}
		var err error
		gen, err = t.listGeneration(states, schema, table)
		return err
	})
	if err != nil {
		return "", err
	}
	defer closePools(nodes)
	if err := t.checkDirtyShares(nodes, q); err != nil {
		return "", err
	}
	// The checks above need one connection of a node, so they find a
	// problem of the block lists also under a low limit. The work below
	// needs narrowConns.
	if limitErr != nil {
		return "", limitErr
	}
	if err := t.freshOnNodes(nodes, q); err != nil {
		return "", err
	}
	filter, err := t.differenceFilter(nodes, q)
	if err != nil {
		return "", err
	}
	if err := t.sameGeneration(nodes, schema, table, gen); err != nil {
		return "", err
	}
	if err := t.sameShape(nodes, q); err != nil {
		return "", err
	}
	return filter, nil
}

// sameShape returns ErrStaleBlockList if table q on a node no longer has
// the definition that its block list was built for. A change of a column
// type rewrites the rows without a change in the slot, so the hashes do
// not show it. The generation of the block lists is checked after they are
// read, and their shapes were checked when they were read, so it reads
// again only the definition of the table and compares it with the shape
// read then.
func (t *Task) sameShape(nodes []*node, q string) error {
	for _, n := range nodes {
		info := n.tables[q]
		shape, err := queries.GetTableShape(t.Ctx, n.pool, info.schema, info.table)
		if err != nil {
			return fmt.Errorf("node %s: %w", n.name, err)
		}
		if err := staleDefinition(n.name, info, info.shapes[n.name], shape); err != nil {
			return err
		}
	}
	return nil
}

// checkConnLimit returns an error if a strict limit of connections of a
// node, from MaxConnections or from ace.yaml, is below narrowConns.
func (t *Task) checkConnLimit(nodes []*nodeState) error {
	cfg := config.Get()
	for _, n := range nodes {
		limit, set := t.MaxConnections, t.MaxConnections > 0
		if !set {
			limit, set = cfg.ConnectionsFor(t.ClusterName, n.name)
		}
		if set && limit < narrowConns {
			return fmt.Errorf("the limit of %d connections on node %s is below the %d that the block lists need",
				limit, n.name, narrowConns)
		}
	}
	return nil
}

// listGeneration reads the generation of the block list of table
// schema.table on each node. It returns nil only if every node has a block
// list of the table and they all have one generation; it returns
// ErrNoBlockList if no node has one. A node without blockmap has no block
// list. It also returns the generation of the first node.
func (t *Task) listGeneration(states []*nodeState, schema, table string) (time.Time, error) {
	lists := make([]nodeList, len(states))
	for i, n := range states {
		lists[i].node = n.name
		if !n.exists {
			continue
		}
		err := n.pool.QueryRow(t.Ctx, generationSQL(), schema, table).Scan(&lists[i].gen)
		if errors.Is(err, pgx.ErrNoRows) {
			continue
		}
		if err != nil {
			return time.Time{}, fmt.Errorf("node %s: failed to read the block list of %s.%s: %w", n.name, schema, table, err)
		}
		lists[i].found = true
	}
	return lists[0].gen, oneGeneration(lists, schema+"."+table)
}

// sameGeneration returns an error if the block lists of table schema.table
// no longer have the generation gen on every node. When table-diff shows s
// on no node, a build that replaces the block lists can store them while
// table-diff reads the hashes and the bounds, and these can then come from
// different builds. Each build gives a new generation, so the same
// generation after the reads means that no build stored between the reads.
// The error does not wrap the error of the read, so that table-diff then
// compares the whole table and does not stop.
func (t *Task) sameGeneration(nodes []*node, schema, table string, gen time.Time) error {
	states := make([]*nodeState, len(nodes))
	for i, n := range nodes {
		states[i] = n.nodeState
	}
	now, err := t.listGeneration(states, schema, table)
	if err == nil && !now.Equal(gen) {
		err = fmt.Errorf("a build stored new block lists")
	}
	if err != nil {
		return fmt.Errorf("the block list of %s.%s changed while table-diff read it: %v", schema, table, err)
	}
	return nil
}

// nodeList is the block list of a table on one node: found is false if the
// node has none, and gen is its generation.
type nodeList struct {
	node  string
	found bool
	gen   time.Time
}

// oneGeneration returns nil if every node has a block list of table q and
// they all have one generation. With no block list of q on any node it
// returns ErrNoBlockList. With a block list of q on some nodes only, or
// with block lists of different generations, it returns ErrNotOnAllNodes:
// a command did not change every node, and the blocks of the nodes can
// differ. Block lists of one generation come from one build,
// which stored them only after the nodes agreed on the table, so they have
// the same bounds and the same basis encoding.
func oneGeneration(lists []nodeList, q string) error {
	var with, without, gens []string
	same := true
	for _, l := range lists {
		if !l.found {
			without = append(without, l.node)
			continue
		}
		with = append(with, l.node)
		gens = append(gens, fmt.Sprintf("%s: %s", l.node, l.gen.UTC().Format(generationLayout)))
		// lists[0] can have no list; the case of missing lists comes
		// first below, so same is then not used.
		same = same && l.gen.Equal(lists[0].gen)
	}
	switch {
	case len(with) == 0:
		return fmt.Errorf("%w: the nodes have no block list of %s", ErrNoBlockList, q)
	case len(without) > 0:
		return fmt.Errorf("%w: node(s) %s have a block list of %s, and node(s) %s have none. "+
			"HINT: run blockmap build %s, or blockmap teardown-table %s",
			ErrNotOnAllNodes, strings.Join(with, ", "), q, strings.Join(without, ", "), q, q)
	case !same:
		return fmt.Errorf("%w: the block lists of %s on the nodes come from different builds (%s), so their blocks can differ. "+
			"HINT: run blockmap build %s again", ErrNotOnAllNodes, q, strings.Join(gens, ", "), q)
	}
	return nil
}

// checkDirtyShares returns an error if too many blocks of the block list of
// table q are dirty on a node.
func (t *Task) checkDirtyShares(nodes []*node, q string) error {
	for _, n := range nodes {
		if err := t.checkDirtyShare(n, n.tables[q]); err != nil {
			return err
		}
	}
	return nil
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
	read, err := t.streamIfFree(n)
	if err != nil || read {
		return err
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
			return nil, fmt.Errorf("node %s has %d blocks of %s and node %s has %d",
				n.name, len(list), q, nodes[0].name, len(lists[0]))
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
