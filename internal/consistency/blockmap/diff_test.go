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
	"slices"
	"testing"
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
