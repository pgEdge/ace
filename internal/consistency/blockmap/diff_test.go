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
	same := []nodeList{{node: "n1", found: true, gen: g}, {node: "n2", found: true, gen: g.In(time.FixedZone("CET", 3600))}}
	if err := oneGeneration(same, "public.t"); err != nil {
		t.Fatalf("oneGeneration of one generation gave %v", err)
	}
	none := []nodeList{{node: "n1"}, {node: "n2"}}
	if err := oneGeneration(none, "public.t"); !errors.Is(err, ErrNoBlockList) {
		t.Fatalf("oneGeneration of a table on no node gave %v, want ErrNoBlockList", err)
	}
	some := []nodeList{{node: "n1", found: true, gen: g}, {node: "n2", found: true, gen: g}, {node: "n3"}}
	err := oneGeneration(some, "public.t")
	if !errors.Is(err, ErrNotOnAllNodes) {
		t.Fatalf("oneGeneration of a table on some nodes gave %v, want ErrNotOnAllNodes", err)
	}
	if !strings.Contains(err.Error(), "node(s) n1, n2 have a block list") || !strings.Contains(err.Error(), "node(s) n3 have none") {
		t.Fatalf("error %q does not name the nodes", err)
	}
	other := []nodeList{{node: "n1", found: true, gen: g}, {node: "n2", found: true, gen: g.Add(time.Microsecond)}}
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

// TestSameListGeneration checks that block lists count as read from one
// version only when all lists with blocks have one generation, and that the
// structural check refuses a list with no blocks.
func TestSameListGeneration(t *testing.T) {
	g1 := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	g2 := g1.Add(time.Microsecond)
	list := func(gen time.Time, blocks int) nodeBlocks {
		return nodeBlocks{gen: gen, starts: make([]blockStart, blocks)}
	}
	cases := []struct {
		name  string
		lists []nodeBlocks
		want  bool
	}{
		{"same", []nodeBlocks{list(g1, 2), list(g1.In(time.FixedZone("CET", 3600)), 2)}, true},
		{"different", []nodeBlocks{list(g1, 2), list(g2, 2)}, false},
		{"empty list", []nodeBlocks{list(g1, 2), list(time.Time{}, 0)}, true},
	}
	for _, c := range cases {
		if got := sameListGeneration(c.lists); got != c.want {
			t.Errorf("%s: sameListGeneration gave %v", c.name, got)
		}
	}
	one := nodeBlocks{node: "n1", gen: g1, starts: []blockStart{start(nil)}}
	if err := checkStructure("public.t", []nodeBlocks{one, {node: "n2"}}); !errors.Is(err, ErrStructure) {
		t.Fatalf("the structural check of a list with no blocks gave %v", err)
	}
}

// TestHashesDiffer checks that only a block whose hash is not the same on
// all nodes counts as having different hashes; a dirty flag does not.
func TestHashesDiffer(t *testing.T) {
	lists := []nodeBlocks{
		{node: "n1", hashes: [][]byte{{1}, {2}, {3}}, dirty: []bool{false, true, false}},
		{node: "n2", hashes: [][]byte{{1}, {2}, {4}}, dirty: []bool{false, false, false}},
	}
	for i, want := range []bool{false, false, true} {
		if got := hashesDiffer(lists, i); got != want {
			t.Errorf("block %d: hashesDiffer gave %v", i, got)
		}
	}
}
