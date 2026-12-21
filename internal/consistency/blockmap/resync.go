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

	"github.com/jackc/pgx/v5"
	"github.com/pgedge/ace/pkg/logger"
)

// A resync of the structure makes the block list of a table on some nodes
// equal in its starts to the block list of a reference node: it adds the
// starts that a node misses, removes the starts that the reference does not
// have, makes the blocks that change their range dirty without a hash, and
// writes the generation and the previous generation of the reference. It
// copies no hash: each node hashes the changed blocks from its own rows.

// resyncPlan returns the change that makes the starts own of a block list
// equal to the starts ref of another block list, both in key order: the
// starts to add, the starts to remove, and the starts of the blocks that
// keep their start but change their range. A block changes its range when
// a start is added inside it or when the start after it is removed. ok is
// false if a list has no block with the open start first.
func resyncPlan(own, ref [][]string) (add, remove, clear [][]string, ok bool) {
	if len(own) == 0 || len(ref) == 0 || own[0] != nil || ref[0] != nil {
		return nil, nil, nil, false
	}
	inOwn := startSet(own)
	inRef := startSet(ref)
	marked := map[string]bool{}
	mark := func(s []string) {
		if k := startKey(s); !marked[k] {
			marked[k] = true
			clear = append(clear, s)
		}
	}
	// The open start is in both lists, so a start that both lists have is
	// always found before a start that only one of them has.
	var kept []string
	for _, s := range ref {
		if inOwn[startKey(s)] {
			kept = s
			continue
		}
		add = append(add, s)
		mark(kept)
	}
	kept = nil
	for _, s := range own {
		if inRef[startKey(s)] {
			kept = s
			continue
		}
		remove = append(remove, s)
		mark(kept)
	}
	return add, remove, clear, true
}

// startSet returns the starts as a set of their keys.
func startSet(starts [][]string) map[string]bool {
	set := make(map[string]bool, len(starts))
	for _, s := range starts {
		set[startKey(s)] = true
	}
	return set
}

// startKey returns a text that names start in a map. A nil start is the
// open start.
func startKey(start []string) string {
	if start == nil {
		return "open"
	}
	return fmt.Sprintf("%q", start)
}

// resyncTable makes the structure of the block list of table q on the
// nodes targets equal to the one on node ref. The block lists must have the
// same key, hash version and basis encoding: otherwise they come from
// builds that cannot be compared, and only a new build helps.
func resyncTable(ctx context.Context, ref *node, targets []*node, q string) error {
	info := ref.tables[q]
	state, err := readListState(ctx, ref.pool, ref.name, info.schema, info.table)
	if err != nil {
		return err
	}
	gen, err := readGeneration(ctx, ref.pool, ref.name, info.schema, info.table)
	if err != nil {
		return err
	}
	starts, err := readStarts(ctx, ref.pool, info)
	if err != nil {
		return fmt.Errorf("node %s: failed to read the blocks of %s: %w", ref.name, q, err)
	}
	for _, n := range targets {
		if err := resyncNode(ctx, n, q, info.key, state, gen, starts); err != nil {
			return err
		}
		logger.Info("Synced the block list of %s on node %s with node %s, generation %s",
			q, n.name, ref.name, gen.gen.UTC().Format(generationLayout))
	}
	return nil
}

// resyncNode makes the starts of the block list of table q on node n equal
// to starts in one transaction, and writes the generation of ref. key and
// state are the key and the state of the block list of the reference.
func resyncNode(ctx context.Context, n *node, q string, key []string, state listState, ref nodeList, starts [][]string) error {
	info := n.tables[q]
	err := pgx.BeginFunc(ctx, n.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout = '"+structureLockTimeout+"'"); err != nil {
			return err
		}
		own, err := readListState(ctx, tx, n.name, info.schema, info.table)
		if err != nil {
			return err
		}
		if !slices.Equal(info.key, key) || own.version != state.version || own.basis != state.basis {
			return fmt.Errorf("the block list comes from a build that does not match the reference. HINT: run blockmap build %s again", q)
		}
		cur, err := readGeneration(ctx, tx, n.name, info.schema, info.table)
		if err != nil {
			return err
		}
		have, err := readStarts(ctx, tx, info)
		if err != nil {
			return err
		}
		add, remove, clear, ok := resyncPlan(have, starts)
		if !ok {
			return fmt.Errorf("a block list has no block with the open start. HINT: run blockmap build %s again", q)
		}
		return applyStructure(ctx, tx, n, info, structureChange{
			expect: cur.gen, add: add, remove: remove, clear: clear, gen: ref.gen, prev: ref.prev,
		})
	})
	if err != nil {
		return fmt.Errorf("node %s: %w", n.name, err)
	}
	return nil
}

// finishSplits finishes the splits that changed some of the nodes only. For
// each table whose block lists show such a split, it resyncs the structure
// of the nodes behind with a node that has the split. It leaves alone block
// lists of different generations for any other reason: table-diff and check
// report them. Errors go to the log, and the next call tries again. A lock
// that is not free in the lock timeout is not an error to
// report: a rehash or a diff holds it for a short time.
func (t *Task) finishSplits(ctx context.Context, nodes []*node) {
	for _, q := range commonTables(nodes) {
		lists := make([]nodeList, len(nodes))
		var err error
		for i, n := range nodes {
			info := n.tables[q]
			if lists[i], err = readGeneration(ctx, n.pool, n.name, info.schema, info.table); err != nil {
				break
			}
		}
		if err != nil {
			if ctx.Err() == nil {
				logger.Warn("blockmap: could not read the generations of %s: %v", q, err)
			}
			continue
		}
		behind := unfinishedSplit(lists)
		if len(behind) == 0 {
			continue
		}
		ref, targets := splitNodes(nodes, lists, behind)
		err = resyncTable(ctx, ref, targets, q)
		switch {
		case err == nil || ctx.Err() != nil:
		case errors.Is(err, errLockBusy):
			logger.Debug("blockmap: could not finish the split of %s now: %v", q, err)
		default:
			logger.Warn("blockmap: could not finish the split of %s: %v", q, err)
		}
	}
}

// commonTables returns the tables with a block list on every node of nodes,
// in name order.
func commonTables(nodes []*node) []string {
	var names []string
	for _, q := range nodes[0].tableNames() {
		all := true
		for _, n := range nodes[1:] {
			all = all && n.tables[q] != nil
		}
		if all {
			names = append(names, q)
		}
	}
	return names
}

// splitNodes returns a node of nodes with the latest generation in lists,
// the generations of nodes in the same order, and the nodes named behind.
func splitNodes(nodes []*node, lists []nodeList, behind []string) (*node, []*node) {
	ref := 0
	for i, l := range lists {
		if l.gen.After(lists[ref].gen) {
			ref = i
		}
	}
	var targets []*node
	for _, n := range nodes {
		if slices.Contains(behind, n.name) {
			targets = append(targets, n)
		}
	}
	return nodes[ref], targets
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
		if !l.found {
			return nil
		}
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
