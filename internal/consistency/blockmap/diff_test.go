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
// on a node, and also when it is dirty with equal hashes.
func TestBlocksThatDiffer(t *testing.T) {
	ids := []int64{0, 1, 2, 3}
	a := map[int64][]byte{0: {1}, 1: {2}, 2: {3}, 3: {4}}
	b := map[int64][]byte{0: {1}, 1: {9}, 2: {3}, 3: {4}}
	got := blocksThatDiffer(ids, []map[int64][]byte{a, b}, map[int64]bool{2: true})
	if !slices.Equal(got, []int64{1, 2}) {
		t.Fatalf("blocksThatDiffer gave %v, want [1 2]", got)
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
// microsecond, so that it is equal to the value that timestamptz keeps.
func TestNewGeneration(t *testing.T) {
	g := newGeneration()
	if g.Nanosecond()%1000 != 0 || g.Location() != time.UTC {
		t.Fatalf("newGeneration gave %v", g)
	}
}
