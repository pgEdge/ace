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
	"slices"
	"strings"
	"testing"
	"time"
)

// TestBlocksThatDiffer checks that a block differs when its hash differs
// on a node, and also when it is dirty on a node with equal hashes.
func TestBlocksThatDiffer(t *testing.T) {
	a := nodeBlocks{node: "n1", hashes: [][]byte{{1}, {2}, {3}, {4}}, dirty: []bool{false, false, false, false}}
	b := nodeBlocks{node: "n2", hashes: [][]byte{{1}, {9}, {3}, {4}}, dirty: []bool{false, false, true, false}}
	a.starts = make([]blockStart, 4)
	b.starts = a.starts
	got := blocksThatDiffer([]nodeBlocks{a, b})
	if !slices.Equal(got, []int{1, 2}) {
		t.Fatalf("blocksThatDiffer gave %v, want [1 2]", got)
	}
}

// TestCheckGeneration checks that a block list of another generation is
// refused with an error that does not wrap ErrStructure, and that a list
// with no blocks passes, so that the structural check refuses it.
func TestCheckGeneration(t *testing.T) {
	gen := time.Date(2026, 1, 2, 3, 4, 5, 6000, time.UTC)
	one := []blockStart{start(nil)}
	same := nodeBlocks{node: "n1", gen: gen, starts: one}
	other := nodeBlocks{node: "n2", gen: gen.Add(time.Microsecond), starts: one}
	empty := nodeBlocks{node: "n2"}
	if err := checkGeneration("public.t", []nodeBlocks{same, same}, gen); err != nil {
		t.Fatalf("lists of one generation: %v", err)
	}
	err := checkGeneration("public.t", []nodeBlocks{same, other}, gen)
	if err == nil || errors.Is(err, ErrStructure) || !strings.Contains(err.Error(), "node n2") {
		t.Fatalf("a list of another generation gave %v", err)
	}
	if err := checkGeneration("public.t", []nodeBlocks{same, empty}, gen); err != nil {
		t.Fatalf("a list with no blocks: %v", err)
	}
	if err := checkStructure("public.t", []nodeBlocks{same, empty}); !errors.Is(err, ErrStructure) {
		t.Fatalf("the structural check of a list with no blocks gave %v", err)
	}
}

// TestRangeFilter checks that the end of a block is the start of the next
// block, that the first block has no lower bound and the last block no
// upper bound, and that one block that covers the whole key space keeps
// all rows.
func TestRangeFilter(t *testing.T) {
	starts := []blockStart{start(nil), start(ptr("10")), start(ptr("20"))}
	cast := []string{"int4"}
	cases := []struct {
		differ []int
		want   string
	}{
		{[]int{0}, `(("id") < ('10'::int4))`},
		{[]int{1}, `(("id") >= ('10'::int4) AND ("id") < ('20'::int4))`},
		{[]int{2}, `(("id") >= ('20'::int4))`},
		{[]int{0, 2}, `(("id") < ('10'::int4)) OR (("id") >= ('20'::int4))`},
	}
	for _, c := range cases {
		if got := rangeFilter([]string{"id"}, cast, starts, c.differ); got != c.want {
			t.Errorf("rangeFilter(%v) = %s, want %s", c.differ, got, c.want)
		}
	}
	if got := rangeFilter([]string{"id"}, cast, starts[:1], []int{0}); got != "TRUE" {
		t.Errorf("rangeFilter of one block = %s, want TRUE", got)
	}
}

// TestTooDirty checks the limit on dirty blocks in the read of the hashes:
// at the limit the blocks go into the filter, above it table-diff compares
// the whole table.
func TestTooDirty(t *testing.T) {
	cases := []struct {
		dirty, total int
		want         bool
	}{
		{0, 100, false},
		{30, 100, false},
		{31, 100, true},
		{0, 0, false},
		{1, 3, true},
	}
	for _, c := range cases {
		if got := tooDirty(c.dirty, c.total, 30); got != c.want {
			t.Fatalf("tooDirty(%d, %d, 30) = %v, want %v", c.dirty, c.total, got, c.want)
		}
	}
}

// TestOneGeneration checks that block lists on every node of one
// generation pass, also when the times are in other time zones, that a
// table with no block list on any node gives ErrNoBlockList, and that a
// table with a block list on some nodes only or of different generations
// gives ErrNotOnAllNodes that names the nodes.
func TestOneGeneration(t *testing.T) {
	g := time.Date(2026, 12, 14, 15, 4, 5, 123456000, time.UTC)
	same := []nodeList{{"n1", true, g}, {"n2", true, g.In(time.FixedZone("CET", 3600))}}
	if err := oneGeneration(same, "public.t"); err != nil {
		t.Fatalf("oneGeneration of one generation gave %v", err)
	}
	none := []nodeList{{node: "n1"}, {node: "n2"}}
	if err := oneGeneration(none, "public.t"); !errors.Is(err, ErrNoBlockList) {
		t.Fatalf("oneGeneration of a table on no node gave %v, want ErrNoBlockList", err)
	}
	some := []nodeList{{"n1", true, g}, {"n2", true, g}, {node: "n3"}}
	err := oneGeneration(some, "public.t")
	if !errors.Is(err, ErrNotOnAllNodes) {
		t.Fatalf("oneGeneration of a table on some nodes gave %v, want ErrNotOnAllNodes", err)
	}
	if !strings.Contains(err.Error(), "node(s) n1, n2 have a block list") || !strings.Contains(err.Error(), "node(s) n3 have none") {
		t.Fatalf("error %q does not name the nodes", err)
	}
	other := []nodeList{{"n1", true, g}, {"n2", true, g.Add(time.Microsecond)}}
	err = oneGeneration(other, "public.t")
	if !errors.Is(err, ErrNotOnAllNodes) {
		t.Fatalf("oneGeneration of different generations gave %v, want ErrNotOnAllNodes", err)
	}
	for _, want := range []string{"n1: 2026-12-14 15:04:05.123456 UTC", "n2: 2026-12-14 15:04:05.123457 UTC"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q does not name %q", err, want)
		}
	}
}

// TestNewGeneration checks that a new generation has no part below a
// microsecond, so that it is equal to the value that timestamptz keeps, and
// that it is later than the last generation, even one in the future.
func TestNewGeneration(t *testing.T) {
	g := newGeneration(time.Time{})
	if g.Nanosecond()%1000 != 0 || g.Location() != time.UTC {
		t.Fatalf("newGeneration gave %v", g)
	}
	last := time.Now().Add(time.Hour).Truncate(time.Microsecond)
	if g := newGeneration(last); !g.Equal(last.Add(time.Microsecond)) || g.Location() != time.UTC {
		t.Fatalf("newGeneration after %v gave %v", last, g)
	}
	last = time.Now().Add(-time.Hour)
	if g := newGeneration(last); !g.After(last.Add(time.Minute)) {
		t.Fatalf("newGeneration after %v gave %v", last, g)
	}
}
