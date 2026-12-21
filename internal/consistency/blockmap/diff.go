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
// missing there. Before it returns the filter, it marks dirty on every node
// the blocks whose hashes differ. An error that wraps ErrNotOnAllNodes
// means that the table does not have block lists of one generation on
// every node, one that wraps ErrStructure means that the block lists of
// the table fail the structural check, and one that wraps
// utils.ErrTableBusy means that another blockmap command is in the way. An
// error that wraps ErrNoBlockList means that no node has a block list of
// the table. Any other error means that the block lists cannot be used. A
// node without blockmap counts as a node without a block list of the
// table.
//
// The errors that stop table-diff come first: the block lists of the table
// are found to be of one generation and to pass the structural check
// before the share of dirty blocks is checked and before the block lists of
// other tables are read. So a problem that makes table-diff compare the
// whole table, such as too many dirty blocks or a block list of another
// table that cannot be used, cannot hide them.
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
	nodes, err := t.claimedNodes(func(states []*nodeState) error {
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
		return t.listGeneration(states, schema, table)
	})
	if err != nil {
		return "", err
	}
	defer closePools(nodes)
	lists, err := t.loadTableLists(nodes, q)
	if err != nil {
		return "", err
	}
	if err := checkStructure(q, lists); err != nil {
		return "", err
	}
	if err := t.checkDirtyLists(q, lists); err != nil {
		return "", err
	}
	if err := t.loadRest(nodes); err != nil {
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
	if err := t.sameShape(nodes, q); err != nil {
		return "", err
	}
	return filter, nil
}

// sameShape returns ErrStaleBlockList if table q on a node no longer has
// the definition that its block list was built for. A change of a column
// type rewrites the rows without a change in the slot, so the hashes do
// not show it. The block lists that table-diff compares have one
// generation, and their shapes were checked when they were read, so it
// reads again only the definition of the table and compares it with the
// shape read then.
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
// list.
func (t *Task) listGeneration(states []*nodeState, schema, table string) error {
	lists := make([]nodeList, len(states))
	for i, n := range states {
		lists[i].node = n.name
		if !n.exists {
			continue
		}
		var err error
		if lists[i], err = readGeneration(t.Ctx, n.pool, n.name, schema, table); err != nil {
			return err
		}
	}
	return oneGeneration(lists, schema+"."+table)
}

// readGeneration reads the generation and the previous generation of the
// block list of table schema.table on the node with the name node.
func readGeneration(ctx context.Context, db queries.DBQuerier, node, schema, table string) (nodeList, error) {
	l := nodeList{node: node}
	err := db.QueryRow(ctx, generationsSQL(), schema, table).Scan(&l.gen, &l.prev)
	if errors.Is(err, pgx.ErrNoRows) {
		return l, nil
	}
	if err != nil {
		return l, fmt.Errorf("node %s: failed to read the block list of %s.%s: %w", node, schema, table, err)
	}
	l.found = true
	return l, nil
}

// nodeList is the block list of a table on one node: found is false if the
// node has none, and gen is its generation.
type nodeList struct {
	node  string
	found bool
	gen   time.Time
	// prev is the generation that a split of blocks started from, or nil
	// after a build.
	prev *time.Time
}

// oneGeneration returns nil if every node has a block list of table q and
// they all have one generation. With no block list of q on any node it
// returns ErrNoBlockList. With a block list of q on some nodes only, or
// with block lists of different generations, it returns ErrNotOnAllNodes:
// a command did not change every node, and the blocks of the nodes can
// differ. Its text names the nodes behind when the lists are one split
// apart. Block lists of one generation come from one build, which stored
// them only after the nodes agreed on the table, and from the same splits,
// each of which changes every node in one operation, so they have the same
// bounds and the same basis encoding.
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
		if _, behind := unfinishedSplit(lists); len(behind) > 0 {
			var names []string
			for _, i := range behind {
				names = append(names, lists[i].node)
			}
			return fmt.Errorf("%w: a split of the blocks of %s did not finish on node(s) %s (%s). "+
				"HINT: blockmap listen or blockmap update finishes it", ErrNotOnAllNodes, q, strings.Join(names, ", "), strings.Join(gens, ", "))
		}
		return fmt.Errorf("%w: the block lists of %s on the nodes come from different builds (%s), so their blocks can differ. "+
			"HINT: run blockmap build %s again", ErrNotOnAllNodes, q, strings.Join(gens, ", "), q)
	}
	return nil
}

// checkDirtyLists returns an error if more than MaxDirtyPct of the blocks
// of the block lists of table q are dirty on a node.
func (t *Task) checkDirtyLists(q string, lists []nodeBlocks) error {
	for _, l := range lists {
		nDirty := 0
		for _, d := range l.dirty {
			if d {
				nDirty++
			}
		}
		if err := t.checkDirty(l.node, q, nDirty, len(l.dirty)); err != nil {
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
	_, _, _, err := rehashDirty(t.Ctx, n.pool, info, n.name, blockPos{}, 0, nil)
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

// differenceFilter reads the block lists of table q again, with the hashes
// made fresh, and returns the filter of the blocks that differ, or "FALSE"
// when none differs. The blocks are compared by their place in the lists,
// so it reads lists of one generation and runs the structural check on
// them again. Before it returns the filter, it marks dirty on every node
// the blocks whose hashes differ, so the next hash of such a block is made
// again from its rows, also when the hash read now was made with wrong
// bounds.
func (t *Task) differenceFilter(nodes []*node, q string) (string, error) {
	lists, err := t.readStableLists(nodes, q)
	if err != nil {
		return "", err
	}
	if err := checkStructure(q, lists); err != nil {
		return "", err
	}
	differ := blocksThatDiffer(lists)
	logger.Info("blockmap: %d blocks of %s differ", len(differ), q)
	if len(differ) == 0 {
		return "FALSE", nil
	}
	if len(differ) > maxFilterBlocks {
		return "", fmt.Errorf("%d blocks of %s differ, more than %d", len(differ), q, maxFilterBlocks)
	}
	if err := t.markDiffering(nodes, q, lists, differ); err != nil {
		return "", err
	}
	return rangeFilter(nodes[0].tables[q].key, nodes[0].tables[q].keyCastTypes(nodes[0].name), lists[0].starts, differ), nil
}

// markDiffering marks dirty on every node each block at a place in differ
// whose hash is not the same in all lists. A block that is already dirty,
// or that another session holds, for example while it hashes the block, is
// not marked: if its hash still differs, a later table-diff marks it.
func (t *Task) markDiffering(nodes []*node, q string, lists []nodeBlocks, differ []int) error {
	for _, n := range nodes {
		info := n.tables[q]
		for _, i := range differ {
			if !hashesDiffer(lists, i) {
				continue
			}
			stmt, args := markDifferingSQL(info, boundOf(lists[0].starts[i]))
			if _, err := n.pool.Exec(t.Ctx, stmt, args...); err != nil {
				return fmt.Errorf("node %s: failed to mark a block of %s dirty: %w", n.name, q, err)
			}
		}
	}
	return nil
}

// hashesDiffer reports whether the hash of the block at the place i is not
// the same in all lists.
func hashesDiffer(lists []nodeBlocks, i int) bool {
	for _, l := range lists {
		if !bytes.Equal(l.hashes[i], lists[0].hashes[i]) {
			return true
		}
	}
	return false
}

// loadTableLists reads table q on every node and then its block list there.
// The read of the table refuses a block list that cannot be used, for
// example one of another layout.
func (t *Task) loadTableLists(nodes []*node, q string) ([]nodeBlocks, error) {
	for _, n := range nodes {
		info, err := t.loadBuiltTable(n, q)
		if err != nil {
			return nil, err
		}
		n.tables[q] = info
	}
	return t.readStableLists(nodes, q)
}

// listReadTries is the number of times that a command reads the block
// lists of a table before it gives up because they keep changing.
const listReadTries = 3

// readStableLists reads the block lists of table q on every node. Each
// list comes with the generation read in the same statement as its blocks,
// so the lists come from one version of the block lists when all of them
// have one generation, and only then can the structural check judge them.
// If the generations differ, it reads the lists again, up to listReadTries
// times. Then it checks the generations of the nodes once more: block
// lists that stay of different generations give ErrNotOnAllNodes, and
// lists that only kept changing give ErrListsChanged, which is not a
// structural error.
func (t *Task) readStableLists(nodes []*node, q string) ([]nodeBlocks, error) {
	for try := 0; try < listReadTries; try++ {
		lists, err := t.readBlockLists(nodes, q)
		if err != nil {
			return nil, err
		}
		if sameListGeneration(lists) {
			return lists, nil
		}
		logger.Debug("blockmap: the block lists of %s changed while they were read", q)
	}
	info := nodes[0].tables[q]
	if err := t.listGeneration(statesOf(nodes), info.schema, info.table); err != nil {
		return nil, err
	}
	return nil, fmt.Errorf("%w: the block lists of %s changed each time in %d reads", ErrListsChanged, q, listReadTries)
}

// statesOf returns the states of nodes, in the same order.
func statesOf(nodes []*node) []*nodeState {
	states := make([]*nodeState, len(nodes))
	for i, n := range nodes {
		states[i] = n.nodeState
	}
	return states
}

// sameListGeneration reports whether all lists with blocks have one
// generation. A list with no blocks has no generation: a build stores a
// whole list in one transaction, so no build gives an empty list, and the
// structural check refuses it.
func sameListGeneration(lists []nodeBlocks) bool {
	var gen *time.Time
	for _, l := range lists {
		if len(l.starts) == 0 {
			continue
		}
		if gen != nil && !l.gen.Equal(*gen) {
			return false
		}
		gen = &l.gen
	}
	return true
}

// readBlockLists reads the block list of table q on every node, with the
// hashes and the dirty flags of the blocks.
func (t *Task) readBlockLists(nodes []*node, q string) ([]nodeBlocks, error) {
	lists := make([]nodeBlocks, len(nodes))
	for i, n := range nodes {
		l, err := readNodeBlocks(t.Ctx, n.pool, n.name, n.tables[q])
		if err != nil {
			return nil, err
		}
		lists[i] = l
	}
	return lists, nil
}

// readNodeBlocks reads with db the block list of the table on the node with
// the name node, with the hashes and the dirty flags of the blocks, and its
// generation read in the same statement.
func readNodeBlocks(ctx context.Context, db queries.DBQuerier, node string, info *tableInfo) (nodeBlocks, error) {
	l := nodeBlocks{node: node}
	rows, err := db.Query(ctx, blockListSQL(info), info.schema, info.table)
	if err != nil {
		return l, fmt.Errorf("node %s: failed to read the blocks of %s.%s: %w", node, info.schema, info.table, err)
	}
	defer rows.Close()
	for rows.Next() {
		vals, dest := scanStart(len(info.key))
		var gen *time.Time
		var h []byte
		var isDirty bool
		if err := rows.Scan(append(append([]any{&gen}, dest...), &h, &isDirty)...); err != nil {
			return l, err
		}
		if gen != nil {
			l.gen = *gen
		}
		l.starts = append(l.starts, vals)
		l.hashes = append(l.hashes, h)
		l.dirty = append(l.dirty, isDirty)
	}
	return l, rows.Err()
}

// checkDirtyShare returns an error if more than MaxDirtyPct of the blocks
// of the table are dirty on node n.
func (t *Task) checkDirtyShare(n *node, info *tableInfo) error {
	var dirty, total int
	if err := n.pool.QueryRow(t.Ctx, dirtyShareSQL(info)).Scan(&dirty, &total); err != nil {
		return err
	}
	return t.checkDirty(n.name, info.schema+"."+info.table, dirty, total)
}

// checkDirty returns an error if dirty is more than MaxDirtyPct of the total
// blocks of table q on the node.
func (t *Task) checkDirty(node, q string, dirty, total int) error {
	if !tooDirty(dirty, total, t.MaxDirtyPct) {
		return nil
	}
	return fmt.Errorf("%d of %d blocks of %s are dirty on node %s, more than %.0f%%",
		dirty, total, q, node, t.MaxDirtyPct)
}

// tooDirty reports whether more than maxPct percent of total blocks are
// dirty.
func tooDirty(dirty, total int, maxPct float64) bool {
	return total > 0 && float64(dirty)*100 > maxPct*float64(total)
}

// blocksThatDiffer returns the places, in key order, of the blocks that
// are dirty on a node or whose hash is not the same on all nodes. A block
// can become dirty again after the block list was made fresh; its hash
// then may not show the change. The lists must have the same blocks.
func blocksThatDiffer(lists []nodeBlocks) []int {
	var differ []int
	for i := range lists[0].starts {
		differs := hashesDiffer(lists, i)
		for _, l := range lists {
			differs = differs || l.dirty[i]
		}
		if differs {
			differ = append(differ, i)
		}
	}
	return differ
}

// rangeFilter returns a WHERE expression on the table with the key columns
// key that keeps the rows of the blocks at the places differ of a block
// list, given by the starts of its blocks. The end of a block is the start
// of the next block. The bounds are SQL literals with the cast types cast.
// The expression is TRUE when the only block of the list differs: that
// block has no bounds.
func rangeFilter(key, cast []string, starts []blockStart, differ []int) string {
	lhs := keyTuple(key)
	var ranges []string
	for _, i := range differ {
		b := blockRange{start: boundOf(starts[i])}
		if i+1 < len(starts) {
			b.end = boundOf(starts[i+1])
		}
		cond := rangeCondition(lhs, cast, b)
		if cond == "" {
			return "TRUE"
		}
		ranges = append(ranges, cond)
	}
	return strings.Join(ranges, " OR ")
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
