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
	"reflect"
	"testing"

	"github.com/jackc/pgx/v5"
)

// splitOneNode adds starts to the first block of s.t on node n only, as a
// split that stopped after the commit of that node.
func splitOneNode(t *testing.T, n *node, starts [][]string) {
	t.Helper()
	ctx := context.Background()
	gen := testGeneration(t, n).gen
	err := pgx.BeginFunc(ctx, n.pool, func(tx pgx.Tx) error {
		return applyStructure(ctx, tx, n, n.tables["s.t"], structureChange{
			expect: gen, add: starts, clear: [][]string{nil}, gen: newGeneration(gen), prev: &gen,
		})
	})
	if err != nil {
		t.Fatalf("node %s: %v", n.name, err)
	}
}

// TestFinishSplits checks that a split that changed one node only is
// finished on the other node: the node gets the new starts, the block that
// lost rows to them becomes dirty without a hash, the other blocks keep
// their hashes, and the node gets the generations of the split.
func TestFinishSplits(t *testing.T) {
	ended := true
	nodes := structureTestNodes(t, &ended, "a", "b")
	for _, n := range nodes {
		testHashAll(t, n)
	}
	splitOneNode(t, nodes[0], [][]string{{"3"}, {"6"}})
	(&Task{}).finishSplits(context.Background(), nodes)
	want := [][]string{nil, {"3"}, {"6"}, {"10"}}
	if got := testStarts(t, nodes[1]); !reflect.DeepEqual(got, want) {
		t.Fatalf("starts on n2 = %v, want %v", got, want)
	}
	if got := testDirty(t, nodes[1]); !reflect.DeepEqual(got, [][]string{nil, {"3"}, {"6"}}) {
		t.Fatalf("dirty blocks on n2 = %v", got)
	}
	g1, g2 := testGeneration(t, nodes[0]), testGeneration(t, nodes[1])
	if !g1.gen.Equal(g2.gen) || g2.prev == nil || !g1.prev.Equal(*g2.prev) {
		t.Fatalf("generations on n2 = %v, %v; want %v, %v", g2.gen, g2.prev, g1.gen, *g1.prev)
	}
}

// TestFinishSplitsLeavesOtherLists checks that block lists of different
// generations that do not show one unfinished split are left alone.
func TestFinishSplitsLeavesOtherLists(t *testing.T) {
	ended := true
	nodes := structureTestNodes(t, &ended, "a", "b")
	splitOneNode(t, nodes[0], [][]string{{"3"}})
	splitOneNode(t, nodes[0], [][]string{{"1"}})
	(&Task{}).finishSplits(context.Background(), nodes)
	if got := testStarts(t, nodes[1]); !reflect.DeepEqual(got, [][]string{nil, {"10"}}) {
		t.Fatalf("starts on n2 = %v, want them unchanged", got)
	}
}

// TestResyncRemovesStarts checks that a resync removes the starts that the
// reference does not have, and makes the block before a removed one dirty
// without a hash, as it gets the rows of the removed block.
func TestResyncRemovesStarts(t *testing.T) {
	ended := true
	nodes := structureTestNodes(t, &ended, "a", "b")
	info := nodes[1].tables["s.t"]
	if _, err := nodes[1].pool.Exec(context.Background(), `INSERT INTO `+blockTableName(info.schema, info.table)+
		` (s_1) VALUES (20), (30)`); err != nil {
		t.Fatal(err)
	}
	testHashAll(t, nodes[1])
	list := testGeneration(t, nodes[0])
	list.prev = &list.gen
	if err := resyncTable(context.Background(), nodes[0], list, nodes[1:], "s.t"); err != nil {
		t.Fatal(err)
	}
	if got := testStarts(t, nodes[1]); !reflect.DeepEqual(got, [][]string{nil, {"10"}}) {
		t.Fatalf("starts on n2 = %v", got)
	}
	if got := testDirty(t, nodes[1]); !reflect.DeepEqual(got, [][]string{{"10"}}) {
		t.Fatalf("dirty blocks on n2 = %v", got)
	}
}

// TestResyncFromOldRead checks that a resync does not change a block list
// when another command finished the split and split more blocks after the
// resync read the reference node. If the old read were written, the block
// lists would be two splits apart, and no command would finish them.
func TestResyncFromOldRead(t *testing.T) {
	ended := true
	nodes := structureTestNodes(t, &ended, "a", "b")
	ctx := context.Background()
	splitOneNode(t, nodes[0], [][]string{{"3"}, {"6"}})
	ref, starts := testGeneration(t, nodes[0]), testStarts(t, nodes[0])

	(&Task{}).finishSplits(ctx, nodes)
	for _, s := range []string{"12", "14"} {
		c := splitCandidate{node: nodes[0].name, q: "s.t", start: []string{"10"}}
		if err := (&Task{}).applySplit(ctx, nodes, c, testGeneration(t, nodes[0]).gen, [][]string{{s}}); err != nil {
			t.Fatal(err)
		}
	}

	if err := resyncNode(ctx, nodes[1], "s.t", ref, starts); !errors.Is(err, errNotOneGeneration) {
		t.Errorf("a resync from an old read gave %v, want errNotOneGeneration", err)
	}
	if err := resyncTable(ctx, nodes[0], ref, nodes[1:], "s.t"); !errors.Is(err, errNotOneGeneration) {
		t.Errorf("a resync from a reference that changed gave %v, want errNotOneGeneration", err)
	}
	if a, b := testStarts(t, nodes[0]), testStarts(t, nodes[1]); !reflect.DeepEqual(a, b) {
		t.Errorf("starts on n1 = %v, on n2 = %v, want them equal", a, b)
	}
	if a, b := testGeneration(t, nodes[0]), testGeneration(t, nodes[1]); !a.gen.Equal(b.gen) {
		t.Errorf("generation on n1 = %v, on n2 = %v, want them equal", a.gen, b.gen)
	}
}
