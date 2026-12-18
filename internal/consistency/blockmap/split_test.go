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
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/pgedge/ace/internal/consistency/slicer"
)

// TestSplitQueue checks that the queue keeps one entry per block, gives the
// entries in the order they came, and knows a block until it is done.
func TestSplitQueue(t *testing.T) {
	q := newSplitQueue()
	a := splitCandidate{node: "n1", q: "public.t", start: nil}
	b := splitCandidate{node: "n2", q: "public.t", start: []string{"5"}}
	q.add(a)
	q.add(b)
	q.add(splitCandidate{node: "n2", q: "public.t", start: nil})
	if !q.has("public.t", nil) || !q.has("public.t", []string{"5"}) || q.has("public.t", []string{"6"}) {
		t.Fatalf("has does not match the added blocks")
	}
	c, ok := q.next()
	if !ok || !reflect.DeepEqual(c, a) {
		t.Fatalf("next gave %v, %v, want %v", c, ok, a)
	}
	if !q.has("public.t", nil) {
		t.Fatalf("a block must stay known while it is split")
	}
	q.done(c)
	if q.has("public.t", nil) {
		t.Fatalf("a block must not be known after done")
	}
	if c, ok = q.next(); !ok || !reflect.DeepEqual(c, b) {
		t.Fatalf("next gave %v, %v, want %v", c, ok, b)
	}
	if _, ok = q.next(); ok {
		t.Fatalf("the queue must be empty")
	}
}

// TestSplitRules checks the threshold of a candidate and the limit of new
// blocks of one split.
func TestSplitRules(t *testing.T) {
	if grown(2000, 1000) || !grown(2001, 1000) || grown(1e9, 0) {
		t.Fatalf("a block is a candidate only above twice a positive block size")
	}
	for total, want := range map[int64]int{1: 1, 99: 1, 200: 2, 5000: 50, 1e6: 100} {
		if got := splitLimit(total); got != want {
			t.Errorf("splitLimit(%d) = %d, want %d", total, got, want)
		}
	}
}

// TestNewStarts checks the starts that a split takes from a cut.
func TestNewStarts(t *testing.T) {
	blk := func(rows int64, start, end []string) slicer.Block {
		return slicer.Block{Rows: rows, Start: start, End: end}
	}
	k := func(v string) []string { return []string{v} }
	whole := []slicer.Block{blk(10, k("a"), k("b")), blk(10, k("b"), k("c")), blk(4, k("c"), k("z"))}
	if got := newStarts(whole, false, k("z"), 100); !reflect.DeepEqual(got, [][]string{k("b"), k("c")}) {
		t.Errorf("three parts gave %v", got)
	}
	if got := newStarts(whole[:1:1], false, k("b"), 100); got != nil {
		t.Errorf("one part gave %v", got)
	}
	two := []slicer.Block{blk(10, k("a"), k("b")), blk(4, k("b"), k("z"))}
	if got := newStarts(two, false, k("z"), 100); got != nil {
		t.Errorf("two parts gave %v", got)
	}
	// The cut of the first block starts with an empty block below the
	// first key. It is not a part, and its end is not a new start: the
	// first block keeps it with the first part.
	open := []slicer.Block{blk(0, nil, k("a")), blk(10, k("a"), k("b")), blk(4, k("b"), nil)}
	if got := newStarts(open, true, nil, 100); got != nil {
		t.Errorf("two parts after the empty block gave %v", got)
	}
	open = append(open[:2:2], blk(10, k("b"), k("c")), blk(1, k("c"), nil))
	if got := newStarts(open, true, nil, 100); !reflect.DeepEqual(got, [][]string{k("b"), k("c")}) {
		t.Errorf("three parts after the empty block gave %v", got)
	}
	if got := newStarts(open, true, nil, 1); !reflect.DeepEqual(got, [][]string{k("b")}) {
		t.Errorf("three parts after the empty block with one new start gave %v", got)
	}
	if got := newStarts([]slicer.Block{blk(0, nil, nil)}, true, nil, 100); got != nil {
		t.Errorf("a cut of an empty first block gave %v", got)
	}
	// A cut that stopped early has no block that ends at the end.
	stopped := []slicer.Block{blk(10, k("a"), k("b")), blk(10, k("b"), k("c")), blk(10, k("c"), k("d"))}
	if got := newStarts(stopped, false, nil, 2); !reflect.DeepEqual(got, [][]string{k("b"), k("c")}) {
		t.Errorf("a stopped cut gave %v", got)
	}
}

// TestAlignPlan checks the starts that an alignment adds and the blocks
// that it makes dirty.
func TestAlignPlan(t *testing.T) {
	k := func(v string) []string { return []string{v} }
	own := [][]string{nil, k("c"), k("m")}
	newer := [][]string{nil, k("a"), k("b"), k("c"), k("m"), k("p")}
	missing, owners, ok := alignPlan(own, newer)
	if !ok || !reflect.DeepEqual(missing, [][]string{k("a"), k("b"), k("p")}) || !reflect.DeepEqual(owners, [][]string{nil, k("m")}) {
		t.Fatalf("alignPlan gave %v, %v, %v", missing, owners, ok)
	}
	if _, _, ok := alignPlan([][]string{nil, k("x")}, newer); ok {
		t.Fatalf("a start that the newer list does not have must be refused")
	}
}

// TestUnfinishedSplit checks that only block lists one split apart count
// as an unfinished split, and that the check of the generations then names
// the nodes behind and asks for listen or update.
func TestUnfinishedSplit(t *testing.T) {
	g := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	g2 := g.Add(time.Second)
	other := g.Add(-time.Second)
	lists := []nodeList{
		{node: "n1", found: true, gen: g2, prev: &g},
		{node: "n2", found: true, gen: g},
		{node: "n3", found: true, gen: g2, prev: &g},
	}
	if got := unfinishedSplit(lists); !reflect.DeepEqual(got, []string{"n2"}) {
		t.Fatalf("unfinishedSplit gave %v", got)
	}
	err := oneGeneration(lists, "public.t")
	if !errors.Is(err, ErrNotOnAllNodes) || !strings.Contains(err.Error(), "did not finish on node(s) n2") ||
		!strings.Contains(err.Error(), "blockmap listen or blockmap update finishes it") {
		t.Fatalf("oneGeneration gave %v", err)
	}
	lists[1].gen = other
	if got := unfinishedSplit(lists); got != nil {
		t.Fatalf("block lists two steps apart gave %v", got)
	}
	if err := oneGeneration(lists, "public.t"); !strings.Contains(err.Error(), "run blockmap build public.t again") {
		t.Fatalf("oneGeneration gave %v", err)
	}
	built := []nodeList{{node: "n1", found: true, gen: g2}, {node: "n2", found: true, gen: g}}
	if got := unfinishedSplit(built); got != nil {
		t.Fatalf("two builds gave %v", got)
	}
}
