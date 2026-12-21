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
// listen, and update when no other command shows s. A split changes the
// generation of the block list on every node and keeps the old generation
// in prev_generation. A split that stopped after it changed some of the
// nodes leaves block lists of two generations, and no new split of the
// table starts until the structure of the nodes behind is resynced with a
// node that has the split.

// Limits of a split.
const (
	// splitLockTries is the number of failed tries to lock in a row after
	// which a split drops its candidate.
	splitLockTries = 5
	// splitMaxNew is the largest number of new blocks of one split.
	splitMaxNew = 100
	// splitMaxPct is the largest number of new blocks of one split, in
	// percent of the blocks of the table.
	splitMaxPct = 1
	// splitStepTimeout bounds each step of a split on one node: the start of
	// the transaction, the change of the block list, the commit and the
	// rollback. So a node that does not answer does not keep the locks of
	// the split on the other nodes, and each node has the full time
	// whatever the number of nodes.
	splitStepTimeout = 10 * time.Second
)

// splitCandidate is a block that had more than twice the target block size
// of rows when node hashed it. The new starts are cut on node.
type splitCandidate struct {
	node  string
	q     string
	start []string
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
// time, until the queue is empty or ctx ends, and reports whether the queue
// had a candidate. One split adds a limited number of blocks, so the last
// new block can still be too large: after each split it becomes a candidate
// too, and its cut shows whether it needs one more split. So the rows of a
// large block are not hashed between its splits. An error of a split goes to
// the log, and the candidate is dropped: if the block is still too large,
// a later hash finds it again. A block list that does not have the
// generation read before the cut is not written to the log: either another
// command changed it, or a split did not finish, and then the command
// finishes it, and table-diff and check report it.
func (t *Task) drainSplits(ctx context.Context, nodes []*node, queue *splitQueue) bool {
	found := false
	for c, ok := queue.next(); ok && ctx.Err() == nil; c, ok = queue.next() {
		found = true
		last, err := t.splitBlock(ctx, nodes, c)
		if err != nil && !errors.Is(err, errNotOneGeneration) && ctx.Err() == nil {
			logger.Warn("blockmap: could not split %s of %s: %v", describeBlock(c.start), c.q, err)
		}
		queue.done(c)
		if last != nil {
			queue.add(splitCandidate{node: c.node, q: c.q, start: last})
		}
	}
	return found
}

// splitBlock splits the block of candidate c on every node of nodes. It
// reads the generation and then cuts the block on the node of c without
// locks. After that it changes all nodes in one operation: it locks the
// metadata row of the table and the row of the block on each node in the
// order of the node names, checks that the generation is the one that it
// read before the cut, adds the new starts and commits node by node. So a
// cut of an older block list is never applied, also not in a later try. A
// lock that it cannot get in the lock timeout of a split ends the try; after
// a few such tries in a row it drops the candidate. It returns the start of
// the last new block, or nil if it did not split the block.
func (t *Task) splitBlock(ctx context.Context, nodes []*node, c splitCandidate) ([]string, error) {
	var sig *node
	for _, n := range nodes {
		if n.tables[c.q] == nil {
			return nil, fmt.Errorf("node %s has no block list of %s", n.name, c.q)
		}
		if n.name == c.node {
			sig = n
		}
	}
	// A candidate comes from a node of the same command, so its node is
	// always in nodes; without it there is nothing to cut.
	if sig == nil {
		return nil, nil
	}
	info := sig.tables[c.q]
	list, err := readGeneration(ctx, sig.pool, sig.name, info.schema, info.table)
	if err != nil {
		return nil, err
	}
	starts, err := cutGrownBlock(ctx, sig, info, c.start)
	if err != nil || len(starts) == 0 {
		return nil, err
	}
	for try := 1; ; try++ {
		err := t.applySplit(ctx, nodes, c, list.gen, starts)
		if err == nil {
			return starts[len(starts)-1], nil
		}
		if !errors.Is(err, errLockBusy) {
			return nil, err
		}
		if try == splitLockTries {
			return nil, fmt.Errorf("%w %d times in a row", err, try)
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
// in one operation. It opens the transactions on all nodes before it takes
// the first lock, so it holds no locks while it connects to a node. It returns errLockBusy if a lock was not free in the
// lock timeout of a split, and errNotOneGeneration if a block list does not
// have the generation gen. If a commit fails after the commit of other
// nodes, the nodes keep two generations until the command finishes the
// split.
func (t *Task) applySplit(ctx context.Context, nodes []*node, c splitCandidate, gen time.Time, starts [][]string) error {
	next := newGeneration(gen)
	sorted := sortedNodes(nodes)
	txs := make([]pgx.Tx, 0, len(sorted))
	defer func() {
		for _, tx := range txs {
			rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), splitStepTimeout)
			_ = tx.Rollback(rctx)
			cancel()
		}
	}()
	for _, n := range sorted {
		sctx, cancel := context.WithTimeout(ctx, splitStepTimeout)
		tx, err := n.pool.Begin(sctx)
		if err == nil {
			txs = append(txs, tx)
			_, err = tx.Exec(sctx, "SET LOCAL lock_timeout = '"+structureLockTimeout+"'")
		}
		cancel()
		if err != nil {
			return fmt.Errorf("node %s: %w", n.name, err)
		}
	}
	for i, n := range sorted {
		sctx, cancel := context.WithTimeout(ctx, splitStepTimeout)
		err := applyStructure(sctx, txs[i], n, n.tables[c.q], structureChange{
			expect: gen, add: starts, clear: [][]string{c.start}, gen: next, prev: &gen,
		})
		cancel()
		if err != nil {
			return err
		}
	}
	// The commits do not follow the cancel of the command: a stop between
	// two commits would leave block lists of two generations.
	commitCtx := context.WithoutCancel(ctx)
	var done []string
	for i, n := range sorted {
		cctx, cancel := context.WithTimeout(commitCtx, splitStepTimeout)
		err := txs[i].Commit(cctx)
		cancel()
		if err != nil {
			msg := "no node confirmed the commit"
			if len(done) > 0 {
				msg = "node(s) " + strings.Join(done, ", ") + " confirmed the commit"
			}
			return fmt.Errorf("node %s: failed to commit the split: %w; %s, the result on the other nodes is not known, "+
				"and listen or update finishes the split", n.name, err, msg)
		}
		done = append(done, n.name)
	}
	logger.Info("Split %s of %s into %d blocks on every node, generation %s",
		describeBlock(c.start), c.q, len(starts)+1, next.UTC().Format(generationLayout))
	return nil
}

// sortedNodes returns nodes in the order of their names, the order in which
// a split locks them.
func sortedNodes(nodes []*node) []*node {
	out := slices.Clone(nodes)
	slices.SortFunc(out, func(a, b *node) int { return strings.Compare(a.name, b.name) })
	return out
}
