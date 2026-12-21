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
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/pgedge/ace/db/queries"
	auth "github.com/pgedge/ace/internal/infra/db"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/logger"
)

// node is one node of a listen or a drain: the state of the node and the
// block lists of its tables, by "schema.table". lists describes the block
// lists that the command read at its start: a stream checks it each time it
// gets the slot. It is empty for the catch-up of build.
type node struct {
	*nodeState
	tables map[string]*tableInfo
	lists  string
	// byOID holds the tables by their oid on the node. A change is matched
	// to its table by oid, so a table that is renamed while a stream runs
	// keeps its marks.
	byOID map[uint32]*tableInfo
}

// loadNodes opens the nodes of the task, shows the claim of the command
// with claimNodes, and reads the tables that have a block list on each
// node. The nodes can have block lists of different tables. claimNodes
// must return an error if blockmap does not exist on a node. The caller
// closes the pools.
func (t *Task) loadNodes(claimNodes func([]*nodeState) error) ([]*node, error) {
	nodes, err := t.claimedNodes(claimNodes)
	if err != nil {
		return nil, err
	}
	if err := t.loadRest(nodes); err != nil {
		closePools(nodes)
		return nil, err
	}
	return nodes, nil
}

// loadRest notes the block lists of each node and reads the tables with a
// block list of that node that are not read yet.
func (t *Task) loadRest(nodes []*node) error {
	if err := readLists(t.Ctx, nodes); err != nil {
		return err
	}
	return t.loadTables(nodes)
}

// claimedNodes opens the nodes of the task and shows the claim of the
// command with claimNodes. It reads no table. claimNodes must return an
// error if blockmap does not exist on a node. The caller closes the pools.
func (t *Task) claimedNodes(claimNodes func([]*nodeState) error) ([]*node, error) {
	states, err := t.openTaskNodes("")
	if err != nil {
		return nil, err
	}
	if err := claimNodes(states); err != nil {
		closeNodes(states)
		return nil, err
	}
	return t.nodesOf(states)
}

// checkStreamNodes returns an error if the options of the task cannot work,
// or if blockmap does not exist on a node. It checks all nodes before a
// stream starts. If blockmap exists on some of the nodes only, the error
// wraps ErrNotOnAllNodes.
func (t *Task) checkStreamNodes(states []*nodeState) error {
	if t.RehashBatch <= 0 || t.RehashInterval <= 0 {
		return fmt.Errorf("the rehash batch and the rehash interval must be positive")
	}
	return onAllNodes(states)
}

// onAllNodes returns an error if blockmap does not exist on a node of
// states. If blockmap exists on some of the nodes only, the error wraps
// ErrNotOnAllNodes.
func onAllNodes(states []*nodeState) error {
	var with, without []string
	for _, n := range states {
		if n.exists {
			with = append(with, n.name)
		} else {
			without = append(without, n.name)
		}
	}
	switch {
	case len(without) == 0:
		return nil
	case len(with) == 0:
		return tableRefusal(states[0])
	}
	return fmt.Errorf("%w: blockmap exists on node(s) %s, but not on node(s) %s. "+
		"HINT: run blockmap init to add it to every node, or blockmap teardown to remove it from every node",
		ErrNotOnAllNodes, strings.Join(with, ", "), strings.Join(without, ", "))
}

// nodesOf returns the nodes of states.
func (t *Task) nodesOf(states []*nodeState) ([]*node, error) {
	var nodes []*node
	for _, s := range states {
		nodes = append(nodes, &node{nodeState: s, tables: map[string]*tableInfo{}})
	}
	return nodes, nil
}

// readLists notes the block lists of each node, so that a stream can later
// check that they did not change.
func readLists(ctx context.Context, nodes []*node) error {
	for _, n := range nodes {
		lists, err := blockLists(ctx, n.pool)
		if err != nil {
			return fmt.Errorf("node %s: failed to read the block lists: %w", n.name, err)
		}
		n.lists = lists
	}
	return nil
}

// blockLists returns one text that names every block list of a node by its
// table and the block table of the build that stored it.
func blockLists(ctx context.Context, db queries.DBQuerier) (string, error) {
	var lists string
	err := db.QueryRow(ctx, blockListsSQL(), config.Get().BlockMap.SchemaName()).Scan(&lists)
	return lists, err
}

// checkLists runs each time a stream of node n gets the slot. The block
// lists of the node must be the ones that the stream read before: the same
// tables, each with the block table of the same build. A build stores a
// block list only while it shows the claim s, so they cannot change while a
// stream of a blockmap command holds the slot. If they changed while no
// stream held the slot, the stream does not know a block list and would
// skip the changes of its table: it stops. A change of the structure of a
// block list keeps its block table, so it does not count as a change.
func checkLists(ctx context.Context, n *node) error {
	lists, err := blockLists(ctx, n.pool)
	if err != nil {
		return fmt.Errorf("failed to read the block lists: %w", err)
	}
	if lists != n.lists {
		return fmt.Errorf("%w on node %s since the stream started; start it again", ErrListsChanged, n.name)
	}
	return nil
}

// loadTables reads on each node the tables with a block list of that node
// that the node does not have yet, and adds them to the node.
func (t *Task) loadTables(nodes []*node) error {
	for _, n := range nodes {
		names, err := builtTables(t.Ctx, n.pool)
		if err != nil {
			return fmt.Errorf("node %s: failed to read the tables with a block list: %w", n.name, err)
		}
		for _, q := range names {
			if n.tables[q] != nil {
				continue
			}
			if n.tables[q], err = t.loadBuiltTable(n, q); err != nil {
				return err
			}
		}
		n.readOIDs()
	}
	return nil
}

// readOIDs fills byOID with the oid of every table of node n. It takes the
// oid that was read with the definition of the table, so the oid and the
// definition always belong to one table.
func (n *node) readOIDs() {
	n.byOID = map[uint32]*tableInfo{}
	for _, info := range n.tables {
		n.byOID[info.oids[n.name]] = info
	}
}

// takeStreamWhereFree adds s to the claim of the command on every node
// where no other blockmap command shows s. It runs before the command reads
// the block lists. A build stores block lists only while it shows s on
// every node, so while the command shows s on one node, no build stores,
// and the block lists that the command reads stay the same for its whole
// run. A command that shows s on no node reads no slot and does not have
// this guarantee: table-diff then checks after its reads that the
// generation of its block lists did not change, and update does not run
// next to a build that replaces a block list, because both show u.
func (t *Task) takeStreamWhereFree(states []*nodeState) error {
	for _, n := range states {
		if _, err := t.takeStream(n, false); err != nil {
			return err
		}
	}
	return nil
}

// streamIfFree reads the slot of node n up to now, if the command shows s
// there and no process outside blockmap reads the slot, and reports
// whether it did.
func (t *Task) streamIfFree(n *node) (bool, error) {
	if !n.claim.has(letterStream) {
		return false, nil
	}
	err := t.stream(t.Ctx, n, false)
	// A slot that another process reads counts as a slot not read.
	if errors.Is(err, ErrSlotBusy) {
		return false, nil
	}
	return err == nil, err
}

// claimListen returns an error if the options of listen are not valid, if
// the nodes cannot be streamed or if a blockmap command is in the way of
// listen on a node, and then adds s to
// the claim of listen on every node. Where another command shows s, it
// waits, and keeps the nodes that it already has. Every command that waits
// for s takes it in the order of the node names: with any other order, two
// such commands could each hold s on one node and wait for each other
// forever.
func (t *Task) claimListen(states []*nodeState) error {
	if err := t.checkSlotWait(); err != nil {
		return err
	}
	if err := t.checkStreamNodes(states); err != nil {
		return err
	}
	if err := t.checkConflicts(states, ""); err != nil {
		return err
	}
	for _, n := range sortedByName(states) {
		if _, err := t.takeStream(n, true); err != nil {
			return err
		}
	}
	return nil
}

// claimUpdate returns an error if the nodes cannot be streamed, and
// otherwise shows the claim u on every node and then adds s where no other
// blockmap command shows it.
func (t *Task) claimUpdate(states []*nodeState) error {
	if err := t.checkStreamNodes(states); err != nil {
		return err
	}
	if err := t.claimNodes(states, claimSet(letterUpdate), ""); err != nil {
		return err
	}
	return t.takeStreamWhereFree(states)
}

// loadBuiltTable reads the table q, "schema.table", on node n and checks
// that its block list on the node can be compared with new hashes. New
// hashes use the basis encoding of the block list.
func (t *Task) loadBuiltTable(n *node, q string) (*tableInfo, error) {
	schema, table, err := splitTableName(q)
	if err != nil {
		return nil, err
	}
	state, err := readListState(t.Ctx, n.pool, n.name, schema, table)
	if err != nil {
		return nil, err
	}
	info, err := loadTable(t.Ctx, []*nodeState{n.nodeState}, schema, table, state.basis)
	if err != nil {
		return nil, err
	}
	if err := checkHashVersion(n.name, info, state); err != nil {
		return nil, err
	}
	info.blockSize = state.blockSize
	return info, nil
}

// listState is what a node stores about the block list of a table: the
// hash version and the basis encoding of its hashes, and the definition of
// the table that it was built for.
type listState struct {
	version int
	basis   string
	built   queries.TableShape
	// blockSize is the target number of rows of a block, 0 if the size of
	// a block does not matter.
	blockSize int64
	// layout is the comment of the block table, or nil.
	layout *string
}

// readListState reads the state of the block list of table schema.table on
// node nodeName.
func readListState(ctx context.Context, db queries.DBQuerier, nodeName, schema, table string) (listState, error) {
	var s listState
	err := db.QueryRow(ctx, listStateSQL(), schema, table, config.Get().BlockMap.SchemaName()).
		Scan(&s.version, &s.basis, &s.built, &s.blockSize, &s.layout)
	if err != nil {
		return listState{}, fmt.Errorf("node %s: failed to read the block list of %s.%s: %w", nodeName, schema, table, err)
	}
	return s, nil
}

// checkHashVersion returns ErrStaleBlockList if the block list of the table
// of info on node nodeName, with state s, was hashed with another algorithm
// than the one that this run would use, or for another definition of the
// table than the one in info: its hashes cannot be compared with new ones.
// It also returns ErrStaleBlockList if the block table has another layout
// than the one of this release: ACE does not change a stored block table.
func checkHashVersion(nodeName string, info *tableInfo, s listState) error {
	if s.layout == nil || *s.layout != blockTableLayout {
		return fmt.Errorf("%w: the block table of %s.%s on node %s has another layout than this release of ACE uses; run blockmap build again",
			ErrStaleBlockList, info.schema, info.table, nodeName)
	}
	if s.version != queries.CurrentHashVersion {
		return fmt.Errorf("%w: the block list of %s.%s on node %s has hash version %d, and this run uses version %d; run blockmap build again",
			ErrStaleBlockList, info.schema, info.table, nodeName, s.version, queries.CurrentHashVersion)
	}
	return staleDefinition(nodeName, info, s.built, info.shapes[nodeName])
}

// staleDefinition returns ErrStaleBlockList if cur, the shape of the table
// of info on node nodeName, differs from built, the shape that the block
// list of the node was built for.
func staleDefinition(nodeName string, info *tableInfo, built, cur queries.TableShape) error {
	if reason := definitionChange(built, cur); reason != "" {
		return fmt.Errorf("%w: %s.%s changed on node %s after blockmap build: %s; run blockmap build again",
			ErrStaleBlockList, info.schema, info.table, nodeName, reason)
	}
	return nil
}

// definitionChange returns how the table now, cur, differs from built, the
// table that a block list was built for, or "". A change of the key or of
// the columns, or a rewrite of the table, makes the block hashes stale: a
// column added with a default, or a change of a column type and back,
// changes the rows without a change in the slot. A rewrite that keeps the
// rows, such as TRUNCATE, VACUUM FULL or CLUSTER, makes the list stale too.
func definitionChange(built, cur queries.TableShape) string {
	if reason := built.KeyChange(cur); reason != "" {
		return reason
	}
	if built.ColumnsChanged(cur) {
		return "the columns changed"
	}
	if built.Rewritten(cur) {
		return "the table was rewritten"
	}
	return ""
}

// builtTables returns the tables with a block list on a node.
func builtTables(ctx context.Context, db queries.DBQuerier) ([]string, error) {
	rows, err := db.Query(ctx, builtTablesSQL())
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// Listen reads the replication slot of blockmap on every node of the task
// until ctx ends, and marks the blocks of the changes dirty. Every
// RehashInterval it also hashes again up to RehashBatch dirty blocks of
// each node, in key order and table by table, around and around. A block
// that another session hashes at the same time is left to it. An error of
// this hashing goes to the log and does not stop listen. Listen shows the
// claim s on every node for its whole run. It waits up to SlotWait until it
// can show s, and reads the block lists only after that.
func (t *Task) Listen(ctx context.Context) error {
	t.command = "listen"
	prev := t.Ctx
	t.Ctx = ctx
	defer func() { t.Ctx = prev }()
	nodes, err := t.loadNodes(t.claimListen)
	if err != nil {
		return err
	}
	defer closePools(nodes)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var queue *splitQueue
	if t.mayChangeStructure(nodes) {
		queue = newSplitQueue()
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	var errs []error
	run := func(n *node, work func(context.Context) error) {
		defer wg.Done()
		if err := work(ctx); err != nil && ctx.Err() == nil {
			logger.Error("blockmap listen on node %s stopped: %v; stopping the other nodes", n.name, err)
			mu.Lock()
			errs = append(errs, fmt.Errorf("node %s: %w", n.name, err))
			mu.Unlock()
			cancel()
		}
	}
	if queue != nil {
		t.finishSplits(ctx, nodes)
		wg.Add(1)
		go func() {
			defer wg.Done()
			t.structureLoop(ctx, nodes, queue, t.RehashInterval)
		}()
	}
	for _, n := range nodes {
		wg.Add(2)
		go run(n, func(ctx context.Context) error { return t.stream(ctx, n, true) })
		go run(n, newRehasher(n, t.RehashBatch, t.RehashInterval, queue).run)
	}
	wg.Wait()
	return errors.Join(errs...)
}

// Update makes the block lists of all tables fresh on every node of the
// task. On a node where no other process reads the slot of blockmap, it
// first reads the slot up to the current WAL position. Where another
// process, such as blockmap listen, reads the slot, that process marks the
// changes, and update only hashes the dirty blocks again. A block that
// another session hashes at the same time is left to it. Update shows the
// claim u for its whole run, so it does not run next to a build that
// replaces a block list. It adds s at its start, before it reads the block
// lists, on every node where no other blockmap command shows s, and keeps
// it until it ends. After it split blocks, it hashes the dirty blocks once
// more, so the blocks of a split do not stay dirty.
func (t *Task) Update() error {
	t.command = "update"
	nodes, err := t.loadNodes(t.claimUpdate)
	if err != nil {
		return err
	}
	defer closePools(nodes)
	var queue *splitQueue
	if t.mayChangeStructure(nodes) {
		queue = newSplitQueue()
		t.finishSplits(t.Ctx, nodes)
	}
	for _, n := range nodes {
		if err := t.updateNode(n, queue); err != nil {
			return fmt.Errorf("node %s: %w", n.name, err)
		}
	}
	if queue == nil || !t.drainSplits(t.Ctx, nodes, queue) {
		return nil
	}
	// The splits left dirty blocks without a hash, and the blocks that
	// waited for a split were not hashed on every node.
	for _, n := range nodes {
		if err := t.rehashNode(n, nil); err != nil {
			return fmt.Errorf("node %s: %w", n.name, err)
		}
	}
	return nil
}

// closePools closes the pools of nodes.
func closePools(nodes []*node) {
	for _, n := range nodes {
		closePool(n.pool)
	}
}

// updateNode makes the block lists of all tables fresh on node n. queue
// gets the candidates for a split, or is nil.
func (t *Task) updateNode(n *node, queue *splitQueue) error {
	read, err := t.streamIfFree(n)
	if err != nil {
		return err
	}
	if !read {
		logger.Info("node %s: another process reads slot %s; hashing the dirty blocks only", n.name, n.slot)
	}
	return t.rehashNode(n, queue)
}

// rehashNode hashes again the dirty blocks of all tables on node n. queue
// gets the candidates for a split, or is nil.
func (t *Task) rehashNode(n *node, queue *splitQueue) error {
	for _, q := range n.tableNames() {
		_, looked, busy, err := rehashDirty(t.Ctx, n.pool, n.tables[q], n.name, blockPos{}, 0, queue)
		if err != nil {
			return err
		}
		logger.Info("Hashed %d dirty blocks of %s on node %s again; %d were busy in another session or wait for a split", looked-busy, q, n.name, busy)
	}
	return nil
}

// tableNames returns the tables of node n in name order.
func (n *node) tableNames() []string {
	names := make([]string, 0, len(n.tables))
	for q := range n.tables {
		names = append(names, q)
	}
	sort.Strings(names)
	return names
}

// slotPosition returns the confirmed position of the slot of blockmap: the
// position where the next stream of the slot starts. Every stream confirms
// only what it has applied, so the changes after it are not applied yet.
func slotPosition(ctx context.Context, db queries.DBQuerier, slot string) (pglogrepl.LSN, error) {
	var p *string
	if err := db.QueryRow(ctx, slotFlushSQL, slot).Scan(&p); err != nil {
		return 0, fmt.Errorf("failed to read the position of slot %s: %w", slot, err)
	}
	if p == nil {
		return 0, fmt.Errorf("slot %s has no confirmed position", slot)
	}
	return pglogrepl.ParseLSN(*p)
}

// stream reads the slot of node n and marks the blocks of the changes
// dirty. A continuous stream runs until ctx ends; a bounded one stops at
// the current WAL position.
func (t *Task) stream(ctx context.Context, n *node, continuous bool) error {
	start, err := slotPosition(ctx, n.pool, n.slot)
	if err != nil {
		return err
	}
	var target pglogrepl.LSN
	if !continuous {
		if target, err = getDrainTargetLSN(ctx, n.pool); err != nil {
			return err
		}
		if target <= start {
			return nil
		}
	}
	s := t.newStream(context.WithoutCancel(ctx), n, continuous, target, connectFunc(n))
	reached, err := s.run(ctx, start)
	if continuous || err != nil {
		return err
	}
	if !reached {
		return fmt.Errorf("the stream of slot %s ended at %s before %s", n.slot, s.appliedLSN(), target)
	}
	return nil
}

// newStream returns a stream of node n that gets its connection from
// connect. Its work runs in work, which the end of the stream does not
// cancel.
func (t *Task) newStream(work context.Context, n *node, continuous bool, target pglogrepl.LSN,
	connect func(ctx context.Context, from pglogrepl.LSN) (replConn, error)) *stream {
	l := &listener{n: n}
	s := &stream{
		continuous: continuous,
		target:     target,
		batchSize:  10_000,
		window:     100 * time.Millisecond,
		quiet:      time.Second,
		retryDelay: 5 * time.Second,
		connect:    connect,
		loadKey: func(rel *pglogrepl.RelationMessage) (*tableKey, error) {
			return n.loadKey(work, n.pool, rel)
		},
		apply: func(item applyItem) error {
			return l.apply(work, item)
		},
	}
	return s
}

// loadKey returns the primary key of the table of a relation message on
// node n, or nil for a table that has no block list of the node: its
// changes are skipped. The primary key must be the one of the block list:
// otherwise the blocks of the changes cannot be found.
func (n *node) loadKey(ctx context.Context, db queries.DBQuerier, rel *pglogrepl.RelationMessage) (*tableKey, error) {
	info := n.byOID[rel.RelationID]
	if info == nil {
		return nil, nil
	}
	key, err := loadTableKey(ctx, db, rel)
	if err != nil || key == nil {
		return key, err
	}
	if err := info.checkKey(n.name, rel, key); err != nil {
		return nil, err
	}
	return key, nil
}

// startOptions returns the options of a stream of the publication pub.
func startOptions(pub string) pglogrepl.StartReplicationOptions {
	return pglogrepl.StartReplicationOptions{PluginArgs: []string{
		"proto_version '1'",
		"publication_names '" + strings.ReplaceAll(pgx.Identifier{pub}.Sanitize(), "'", "''") + "'",
	}}
}

// connectFunc returns the function that opens a replication connection to
// node n and starts the stream of the slot of blockmap. A slot that another
// process uses gives ErrSlotBusy. The command shows the claim s, so that
// process is a process outside blockmap, a walsender of an earlier
// connection that has not ended yet, or a blockmap command that took s
// while this command had no session on the node. Each time the
// stream gets the slot, it checks that the block lists of the node did not
// change.
func connectFunc(n *node) func(ctx context.Context, from pglogrepl.LSN) (replConn, error) {
	return func(ctx context.Context, from pglogrepl.LSN) (replConn, error) {
		c, err := auth.GetReplModeConnectionContext(ctx, n.info)
		if err != nil {
			return nil, fmt.Errorf("failed to get replication connection: %w", err)
		}
		if err := pglogrepl.StartReplication(ctx, c, pgx.Identifier{n.slot}.Sanitize(), from, startOptions(n.publication)); err != nil {
			closeConn(c)
			if isSlotBusyErr(err) {
				return nil, fmt.Errorf("node %s: %w: %v", n.name, ErrSlotBusy, err)
			}
			return nil, fmt.Errorf("StartReplication failed: %w", err)
		}
		logger.Info("Logical replication started on slot %s of node %s from %s", n.slot, n.name, from)
		if err := checkLists(ctx, n); err != nil {
			endAndClose(pgReplConn{conn: c}, 0)
			return nil, err
		}
		return pgReplConn{conn: c}, nil
	}
}

// listener is the applier of one node.
type listener struct {
	n *node
}

// markGroup is the changes of one table in one item: per key column, the
// key texts.
type markGroup struct {
	info  *tableInfo
	cast  []string
	cols  [][]string
	table string
}

// apply marks the blocks of the changes of item dirty in one transaction.
func (l *listener) apply(ctx context.Context, item applyItem) error {
	if len(item.changes) == 0 && len(item.markAll) == 0 {
		return nil
	}
	return pgx.BeginFunc(ctx, l.n.pool, func(tx pgx.Tx) error {
		return l.markIn(ctx, tx, item)
	})
}

// markIn marks the blocks of the changes of item dirty in tx.
func (l *listener) markIn(ctx context.Context, tx pgx.Tx, item applyItem) error {
	if err := l.markAllTables(ctx, tx, item.markAll); err != nil {
		return err
	}
	groups, order := l.groupChanges(item.changes)
	return markGroups(ctx, tx, groups, order)
}

// groupChanges returns the changes of tracked tables per table, and the
// tables in the order of their first change.
func (l *listener) groupChanges(changes []cdcMsg) (map[string]*markGroup, []string) {
	groups := map[string]*markGroup{}
	var order []string
	for _, c := range changes {
		info := l.n.byOID[c.relid]
		if info == nil {
			continue
		}
		q := info.schema + "." + info.table
		g := groups[q]
		if g == nil {
			g = &markGroup{info: info, cast: c.pkey.castTypes, cols: make([][]string, len(c.key)), table: q}
			groups[q] = g
			order = append(order, q)
		}
		for i, v := range c.key {
			g.cols[i] = append(g.cols[i], v)
		}
	}
	return groups, order
}

// markAllTables marks every block of each table of refs dirty, in tx.
func (l *listener) markAllTables(ctx context.Context, tx pgx.Tx, refs []tableRef) error {
	for _, m := range refs {
		info := l.n.byOID[m.relid]
		if info == nil {
			continue
		}
		if _, err := tx.Exec(ctx, markAllSQL(info.schema, info.table)); err != nil {
			return fmt.Errorf("failed to mark the blocks of %s.%s dirty: %w", m.schema, m.table, err)
		}
	}
	return nil
}

// markGroups marks the blocks of the changes of each group dirty, in tx.
func markGroups(ctx context.Context, tx pgx.Tx, groups map[string]*markGroup, order []string) error {
	for _, q := range order {
		g := groups[q]
		var args []any
		for _, col := range g.cols {
			args = append(args, col)
		}
		if _, err := tx.Exec(ctx, markSQL(g.info.schema, g.info.table, g.cast, g.info.keyCols), args...); err != nil {
			return fmt.Errorf("failed to mark the blocks of %s dirty: %w", q, err)
		}
	}
	return nil
}
