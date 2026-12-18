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
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pgedge/ace/internal/consistency/slicer"
	auth "github.com/pgedge/ace/internal/infra/db"
	"github.com/pgedge/ace/pkg/logger"
)

// A block grows when rows are added to its key range. When a hash of a
// block finds more than twice the target block size of rows in it, the
// block becomes a candidate for a split. A split cuts the block on the node
// where it was found into parts of the target size, from its start, and
// adds the starts of the parts to the block list of every node in one
// operation. The old block keeps its start, and it and the new blocks are
// dirty, without a hash. The other blocks do not change.
//
// Only a command that shows s on every node of the cluster splits blocks:
// listen, and update when no other command shows s. So no build stores a
// block list and no other split runs at the same time. A split changes the
// generation of the block list on every node and keeps the old generation
// in prev_generation. A split that stopped after it changed some of the
// nodes leaves block lists of two generations. The next listen or update
// aligns the other nodes with the changed ones before it splits again.

// Limits of a split.
const (
	// splitLockTimeout bounds each wait for a lock of a split, so that a
	// split does not hold the locks of one node while it waits on another.
	splitLockTimeout = "50ms"
	// splitLockTries is the number of failed tries to lock in a row after
	// which a split drops its candidate.
	splitLockTries = 5
	// splitMaxNew is the largest number of new blocks of one split.
	splitMaxNew = 100
	// splitMaxPct is the largest number of new blocks of one split, in
	// percent of the blocks of the table.
	splitMaxPct = 1
)

// errLockBusy means that a split could not get a lock in its lock timeout.
var errLockBusy = errors.New("a lock of the split is busy")

// errNotOneGeneration means that the block lists of the table do not have
// one generation on all nodes.
var errNotOneGeneration = errors.New("the block lists do not have one generation on all nodes")

// splitCandidate is a block that had more than twice the target block size
// of rows when node hashed it. The new starts are cut on node.
type splitCandidate struct {
	node  string
	q     string
	start []string
}

// startKey returns a text that names start in a map. A nil start is the
// open start.
func startKey(start []string) string {
	if start == nil {
		return "open"
	}
	return fmt.Sprintf("%q", start)
}

// splitQueue is the list of split candidates of one command. The rehash of
// dirty blocks adds to it, and the split takes from it. A candidate stays
// known from add until done, so the rehash skips its block while it waits
// for the split and while it is split.
type splitQueue struct {
	mu    sync.Mutex
	items []splitCandidate
	known map[string]bool
	wake  chan struct{}
}

// newSplitQueue returns an empty queue.
func newSplitQueue() *splitQueue {
	return &splitQueue{known: map[string]bool{}, wake: make(chan struct{}, 1)}
}

// add adds c to the queue, unless its block is already known.
func (s *splitQueue) add(c splitCandidate) {
	k := c.q + " " + startKey(c.start)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.known[k] {
		return
	}
	s.known[k] = true
	s.items = append(s.items, c)
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// has reports whether the block of table q that starts at start waits for
// a split or is split now.
func (s *splitQueue) has(q string, start []string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.known[q+" "+startKey(start)]
}

// next takes the first candidate of the queue. ok is false when the queue
// is empty.
func (s *splitQueue) next() (c splitCandidate, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.items) == 0 {
		return c, false
	}
	c = s.items[0]
	s.items = s.items[1:]
	return c, true
}

// done forgets the block of c after its split.
func (s *splitQueue) done(c splitCandidate) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.known, c.q+" "+startKey(c.start))
}

// grown reports whether a block with rows rows is a candidate for a split
// under the target block size size. A size of 0 means that the size of a
// block does not matter.
func grown(rows, size int64) bool {
	return size > 0 && rows > 2*size
}

// splitLimit returns the largest number of new blocks of one split of a
// table with total blocks: a small share of the blocks, never more than a
// fixed number and at least 1.
func splitLimit(total int64) int {
	return int(max(1, min(splitMaxNew, total*splitMaxPct/100)))
}

// drainSplits splits the blocks of the candidates in the queue, one at a
// time, until the queue is empty or ctx ends. An error of a split goes to
// the log, and the candidate is dropped: if the block is still too large,
// a later hash finds it again. After an error other than a busy lock, it
// aligns the nodes, as a split can stop after it changed some of them.
// Block lists of different generations are not written to the log here:
// the alignment that follows reports them when it cannot fix them.
func (t *Task) drainSplits(ctx context.Context, nodes []*node, queue *splitQueue) {
	for c, ok := queue.next(); ok && ctx.Err() == nil; c, ok = queue.next() {
		err := t.splitBlock(ctx, nodes, c)
		if err != nil && !errors.Is(err, errNotOneGeneration) && ctx.Err() == nil {
			logger.Warn("blockmap: could not split %s of %s: %v", describeBlock(c.start), c.q, err)
		}
		if err != nil && !errors.Is(err, errLockBusy) && ctx.Err() == nil {
			t.alignNodes(ctx, nodes)
		}
		queue.done(c)
	}
}

// splitLoop splits the blocks of the candidates of the queue whenever the
// queue gets one, until ctx ends.
func (t *Task) splitLoop(ctx context.Context, nodes []*node, queue *splitQueue) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-queue.wake:
		}
		t.drainSplits(ctx, nodes, queue)
	}
}

// splitBlock splits the block of candidate c on every node of nodes. It
// cuts the block on the node of c without locks, and then changes all nodes
// in one operation: it locks the metadata row of the table and the row of
// the block on each node in the order of the node names, checks that the
// generation is the one that it read before, adds the new starts and
// commits node by node. A lock that it cannot get in the lock timeout of a
// split ends the try; after a few such tries in a row it drops the
// candidate.
func (t *Task) splitBlock(ctx context.Context, nodes []*node, c splitCandidate) error {
	var sig *node
	for _, n := range nodes {
		if n.tables[c.q] == nil {
			return fmt.Errorf("node %s has no block list of %s", n.name, c.q)
		}
		if n.name == c.node {
			sig = n
		}
	}
	// A candidate comes from a node of the same command, so its node is
	// always in nodes; without it there is nothing to cut.
	if sig == nil {
		return nil
	}
	starts, err := cutGrownBlock(ctx, sig, sig.tables[c.q], c.start)
	if err != nil || len(starts) == 0 {
		return err
	}
	for try := 1; ; try++ {
		err := t.applySplit(ctx, nodes, c, starts)
		if !errors.Is(err, errLockBusy) {
			return err
		}
		if try == splitLockTries {
			return fmt.Errorf("%w %d times in a row", err, try)
		}
	}
}

// cutGrownBlock cuts the block of the table of info that starts at start on
// node n into parts of the target block size, from its start, and returns
// the starts of the new blocks in key order. The last part keeps the rest
// of the rows. It returns no starts when the cut gives fewer than 3 parts,
// that is when the block has at most twice the target size of rows now, or
// when the block is no longer in the block list. It gives no more new
// starts than one split may add, and it stops the cut as soon as it has
// them.
func cutGrownBlock(ctx context.Context, n *node, info *tableInfo, start []string) ([][]string, error) {
	end, found, err := blockEnd(ctx, n, info, start)
	if err != nil || !found {
		return nil, err
	}
	var total int64
	if err := n.pool.QueryRow(ctx, countBlocksSQL(info)).Scan(&total); err != nil {
		return nil, fmt.Errorf("node %s: failed to count the blocks of %s.%s: %w", n.name, info.schema, info.table, err)
	}
	limit := splitLimit(total)
	cfg := slicer.Config{
		Schema:    info.schema,
		Table:     info.table,
		Key:       info.key,
		CastTypes: info.castTypes[n.name],
		BlockSize: int(info.blockSize),
		Parts:     1,
		Workers:   1,
	}
	plan := &slicer.Plan{Source: "blockmap split", Parts: []slicer.Part{{Lo: start, Hi: end}}}
	conns, err := auth.AcquireConns(ctx, n.pool, 1)
	if err != nil {
		return nil, fmt.Errorf("node %s: failed to get a connection for the cut: %w", n.name, err)
	}
	// The cut stops as soon as it has enough blocks to give limit new
	// starts and to show at least 3 parts. One block more is taken, as the
	// cut of a block with the open start begins with an empty block below
	// the first key.
	enough := max(limit+1, 3) + 1
	cutCtx, stop := context.WithCancel(ctx)
	defer stop()
	out := make(chan slicer.Block, enough)
	var blocks []slicer.Block
	stopped := false
	collected := make(chan struct{})
	go func() {
		defer close(collected)
		for b := range out {
			if stopped {
				continue
			}
			blocks = append(blocks, b)
			if len(blocks) == enough {
				stopped = true
				stop()
			}
		}
	}()
	_, cutErr := slicer.Cut(cutCtx, slicer.Queriers(conns), cfg, plan, out, func(i int, _ error) { conns[i].Release() })
	close(out)
	<-collected
	// A cut stopped on purpose ends with the error of its cancelled
	// context, which is not a failure.
	if cutErr != nil && !stopped {
		return nil, fmt.Errorf("node %s: failed to cut %s of %s.%s: %w", n.name, describeBlock(start), info.schema, info.table, cutErr)
	}
	slicer.SortBlocks(blocks)
	return newStarts(blocks, start == nil, end, limit), nil
}

// newStarts returns the starts of the new blocks of a cut of one block that
// ends at end, from the blocks that the cut gave, in key order. open is true
// for the block with the open start, whose cut begins with an empty block;
// the old block keeps that empty range together with the first part, so
// every new start divides the rows of the block. Only the last block of the
// cut ends at end; if blocks do not have it, the cut stopped early, and
// the rows after the last block make one more part. It returns none for a
// cut of fewer than 3 parts, and at most limit starts.
func newStarts(blocks []slicer.Block, open bool, end []string, limit int) [][]string {
	if open && len(blocks) > 0 && blocks[0].Rows == 0 {
		blocks = blocks[1:]
	}
	if len(blocks) == 0 {
		return nil
	}
	whole := sameBound(blocks[len(blocks)-1].End, end)
	if whole && len(blocks) < 3 {
		return nil
	}
	if whole {
		blocks = blocks[:len(blocks)-1]
	}
	var starts [][]string
	for _, b := range blocks {
		starts = append(starts, b.End)
	}
	if len(starts) > limit {
		starts = starts[:limit]
	}
	return starts
}

// sameBound reports whether two block bounds are equal; nil is the open
// bound.
func sameBound(a, b []string) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return slices.Equal(a, b)
}

// blockEnd returns the end of the block of the table of info that starts at
// start on node n: the start of the next block, or nil for the last block.
// found is false when the block is not in the block list.
func blockEnd(ctx context.Context, n *node, info *tableInfo, start []string) ([]string, bool, error) {
	vals, dest := scanStart(len(info.key))
	sql, args := blockEndSQL(info, start)
	err := n.pool.QueryRow(ctx, sql, args...).Scan(dest...)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("node %s: failed to read the end of %s of %s.%s: %w", n.name, describeBlock(start), info.schema, info.table, err)
	}
	return boundOf(vals), true, nil
}

// applySplit adds starts to the block list of the table of c on every node
// in one operation. It returns errLockBusy if a lock was not free in the
// lock timeout of a split, and errNotOneGeneration if the block lists do
// not have one generation on all nodes. If a commit fails after the commit
// of other nodes, the nodes keep two generations until the command aligns
// them.
func (t *Task) applySplit(ctx context.Context, nodes []*node, c splitCandidate, starts [][]string) error {
	info := nodes[0].tables[c.q]
	gen, err := oneListGeneration(ctx, nodes, info.schema, info.table)
	if err != nil {
		return err
	}
	next := newGeneration(gen)
	sorted := sortedNodes(nodes)
	txs := make([]pgx.Tx, 0, len(sorted))
	defer func() {
		for _, tx := range txs {
			_ = tx.Rollback(context.WithoutCancel(ctx))
		}
	}()
	for _, n := range sorted {
		tx, err := n.pool.Begin(ctx)
		if err != nil {
			return fmt.Errorf("node %s: %w", n.name, err)
		}
		txs = append(txs, tx)
		if err := splitOnNode(ctx, tx, n, c, starts, gen, next); err != nil {
			return err
		}
	}
	var done []string
	for i, n := range sorted {
		if err := txs[i].Commit(ctx); err != nil {
			msg := "no node confirmed the commit"
			if len(done) > 0 {
				msg = "node(s) " + strings.Join(done, ", ") + " confirmed the commit"
			}
			return fmt.Errorf("node %s: failed to commit the split: %w; %s, the result on the other nodes is not known, "+
				"and the next listen or update aligns the nodes", n.name, err, msg)
		}
		done = append(done, n.name)
	}
	logger.Info("Split %s of %s into %d blocks on every node, generation %s",
		describeBlock(c.start), c.q, len(starts)+1, next.UTC().Format(generationLayout))
	return nil
}

// splitOnNode changes the block list of the table of c on node n in tx: it
// locks the metadata row and the row of the block, checks the generation
// gen, adds the starts as dirty blocks without a hash, makes the block
// dirty without a hash, and writes the generation next with gen as the
// previous one.
func splitOnNode(ctx context.Context, tx pgx.Tx, n *node, c splitCandidate, starts [][]string, gen, next time.Time) error {
	info := n.tables[c.q]
	if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout = '"+splitLockTimeout+"'"); err != nil {
		return fmt.Errorf("node %s: %w", n.name, err)
	}
	var cur time.Time
	err := tx.QueryRow(ctx, lockMetadataSQL(), info.schema, info.table).Scan(&cur)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("node %s: the table has no block list", n.name)
	}
	if err != nil {
		return splitStepError(n, "lock the metadata", err)
	}
	if !cur.Equal(gen) {
		return fmt.Errorf("node %s: %w", n.name, errNotOneGeneration)
	}
	sql, args := lockBlockSQL(info, c.start)
	var one int
	err = tx.QueryRow(ctx, sql, args...).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("node %s: the block is no longer in the block list", n.name)
	}
	if err != nil {
		return splitStepError(n, "lock the block", err)
	}
	if _, err := tx.Exec(ctx, insertStartsSQL(info), startColumns(starts, len(info.key))...); err != nil {
		return splitStepError(n, "add the new blocks", err)
	}
	sql, args = clearBlockSQL(info, c.start)
	if _, err := tx.Exec(ctx, sql, args...); err != nil {
		return splitStepError(n, "mark the block dirty", err)
	}
	if _, err := tx.Exec(ctx, setGenerationSQL(), info.schema, info.table, next, gen); err != nil {
		return splitStepError(n, "store the generation", err)
	}
	return nil
}

// splitStepError returns the error of the step what of a split on node n
// before the commit: it wraps errLockBusy for a lock that was not free in
// the lock timeout of the split, so that the split tries again.
func splitStepError(n *node, what string, err error) error {
	var pgErr *pgconn.PgError
	// 55P03 is lock_not_available, the error of lock_timeout.
	if errors.As(err, &pgErr) && pgErr.Code == "55P03" {
		return fmt.Errorf("node %s: failed to %s: %w", n.name, what, errLockBusy)
	}
	return fmt.Errorf("node %s: failed to %s: %w", n.name, what, err)
}

// startColumns returns the starts as one text array per key column of n
// columns, the parameters of the statement that adds new starts.
func startColumns(starts [][]string, n int) []any {
	cols := make([]any, n)
	for k := 0; k < n; k++ {
		col := make([]string, len(starts))
		for i, s := range starts {
			col[i] = s[k]
		}
		cols[k] = col
	}
	return cols
}

// oneListGeneration returns the generation of the block lists of table
// schema.table, or errNotOneGeneration if the nodes do not have block lists
// of one generation.
func oneListGeneration(ctx context.Context, nodes []*node, schema, table string) (time.Time, error) {
	var gen time.Time
	for i, n := range nodes {
		l, err := readGeneration(ctx, n.pool, n.name, schema, table)
		if err != nil {
			return gen, err
		}
		if !l.found || (i > 0 && !l.gen.Equal(gen)) {
			return gen, errNotOneGeneration
		}
		gen = l.gen
	}
	return gen, nil
}

// sortedNodes returns nodes in the order of their names, the order in which
// a split locks them.
func sortedNodes(nodes []*node) []*node {
	out := slices.Clone(nodes)
	slices.SortFunc(out, func(a, b *node) int { return strings.Compare(a.name, b.name) })
	return out
}

// alignNodes finishes the splits that changed some of the nodes only. For
// every table with block lists of different generations on nodes, it
// changes the nodes behind to the block list of a node with the latest
// generation, if that block list comes from a split of theirs: its
// prev_generation is their generation, and it has all their starts. Then
// it adds the starts that they miss, makes the blocks that lose rows to new
// blocks dirty without a hash, and writes the generation. Otherwise it
// writes to the log that the table needs a new build. Errors go to the log.
func (t *Task) alignNodes(ctx context.Context, nodes []*node) {
	names := map[string]bool{}
	for _, n := range nodes {
		for q := range n.tables {
			names[q] = true
		}
	}
	for _, q := range sortedKeys(names) {
		if err := t.alignTable(ctx, nodes, q); err != nil && ctx.Err() == nil {
			logger.Warn("blockmap: could not align the block lists of %s: %v", q, err)
		}
	}
}

// alignTable aligns the block lists of table q on nodes: it changes the
// nodes behind to the block list of a node with the latest generation when
// that list comes from a split of theirs.
func (t *Task) alignTable(ctx context.Context, nodes []*node, q string) error {
	lists := make([]nodeList, len(nodes))
	for i, n := range nodes {
		info := n.tables[q]
		if info == nil {
			return nil
		}
		l, err := readGeneration(ctx, n.pool, n.name, info.schema, info.table)
		if err != nil {
			return err
		}
		if !l.found {
			return nil
		}
		lists[i] = l
	}
	top := 0
	for i, l := range lists {
		if l.gen.After(lists[top].gen) {
			top = i
		}
	}
	var behind []int
	for i, l := range lists {
		if l.gen.Equal(lists[top].gen) {
			continue
		}
		if lists[top].prev == nil || !lists[top].prev.Equal(l.gen) {
			return fmt.Errorf("the block list of node %s is not one split behind the one of node %s. HINT: run blockmap build %s again",
				l.node, lists[top].node, q)
		}
		behind = append(behind, i)
	}
	if len(behind) == 0 {
		return nil
	}
	src := nodes[top]
	blocks, err := t.readNodeBlocks(src, src.tables[q], q)
	if err != nil {
		return err
	}
	starts := make([][]string, len(blocks.starts))
	for i, s := range blocks.starts {
		starts[i] = boundOf(s)
	}
	for _, i := range behind {
		if err := alignNode(ctx, nodes[i], q, starts, lists[i].gen, lists[top].gen); err != nil {
			return err
		}
		logger.Info("Aligned the block list of %s on node %s with node %s, generation %s",
			q, nodes[i].name, src.name, lists[top].gen.UTC().Format(generationLayout))
	}
	return nil
}

// alignNode changes the block list of table q on node n from the
// generation from to the generation to, whose starts are starts: it adds
// the starts that the node misses and makes the blocks that lose rows to
// them dirty without a hash. It changes nothing if the generation of the
// node is no longer from, or if the node has a start that starts does not
// have.
func alignNode(ctx context.Context, n *node, q string, starts [][]string, from, to time.Time) error {
	info := n.tables[q]
	err := pgx.BeginFunc(ctx, n.pool, func(tx pgx.Tx) error {
		var cur time.Time
		if err := tx.QueryRow(ctx, lockMetadataSQL(), info.schema, info.table).Scan(&cur); err != nil {
			return err
		}
		if !cur.Equal(from) {
			return fmt.Errorf("the generation of the block list changed")
		}
		own, err := readStarts(ctx, tx, info)
		if err != nil {
			return err
		}
		missing, owners, ok := alignPlan(own, starts)
		if !ok {
			return fmt.Errorf("the block list has starts that the newer block list does not have. HINT: run blockmap build %s again", q)
		}
		if len(missing) > 0 {
			if _, err := tx.Exec(ctx, insertStartsSQL(info), startColumns(missing, len(info.key))...); err != nil {
				return err
			}
		}
		for _, o := range owners {
			sql, args := clearBlockSQL(info, o)
			if _, err := tx.Exec(ctx, sql, args...); err != nil {
				return err
			}
		}
		_, err = tx.Exec(ctx, setGenerationSQL(), info.schema, info.table, to, from)
		return err
	})
	if err != nil {
		return fmt.Errorf("node %s: %w", n.name, err)
	}
	return nil
}

// alignPlan compares the starts own of a block list with the starts of a
// newer block list, both in key order. It returns the starts that own
// misses and the starts of own whose blocks lose rows to the missing
// starts. ok is false if own has a start that the newer list does not have.
func alignPlan(own, newer [][]string) (missing, owners [][]string, ok bool) {
	have := make(map[string]bool, len(own))
	for _, s := range own {
		have[startKey(s)] = true
	}
	matched := 0
	var owner []string
	ownerSet := false
	marked := false
	for _, s := range newer {
		if have[startKey(s)] {
			matched++
			owner, ownerSet, marked = s, true, false
			continue
		}
		missing = append(missing, s)
		if ownerSet && !marked {
			owners = append(owners, owner)
			marked = true
		}
	}
	return missing, owners, matched == len(own)
}

// readStarts reads the starts of the blocks of the table of info in tx, in
// key order.
func readStarts(ctx context.Context, tx pgx.Tx, info *tableInfo) ([][]string, error) {
	rows, err := tx.Query(ctx, blockListSQL(info), info.schema, info.table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var starts [][]string
	for rows.Next() {
		vals, dest := scanStart(len(info.key))
		var gen *time.Time
		var h []byte
		var dirty bool
		if err := rows.Scan(append(append([]any{&gen}, dest...), &h, &dirty)...); err != nil {
			return nil, err
		}
		starts = append(starts, boundOf(vals))
	}
	return starts, rows.Err()
}

// sortedKeys returns the keys of m in order.
func sortedKeys(m map[string]bool) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// unfinishedSplit returns the nodes whose block lists are one split behind
// the block lists of the other nodes of lists, or nil if the generations
// of lists do not show such a split. Every node must have a block list.
func unfinishedSplit(lists []nodeList) []string {
	top := lists[0]
	for _, l := range lists {
		if l.gen.After(top.gen) {
			top = l
		}
	}
	var behind []string
	for _, l := range lists {
		if l.gen.Equal(top.gen) {
			if l.prev == nil || (top.prev != nil && !l.prev.Equal(*top.prev)) {
				return nil
			}
			continue
		}
		if top.prev == nil || !top.prev.Equal(l.gen) {
			return nil
		}
		behind = append(behind, l.node)
	}
	return behind
}
