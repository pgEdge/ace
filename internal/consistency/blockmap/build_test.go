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

import "testing"

// TestHashWorkers checks that build starts no more hashing workers than
// blocks and connections, and at least one.
func TestHashWorkers(t *testing.T) {
	cases := []struct{ workers, blocks, conns, want int }{
		{4, 100, 10, 4},
		{100000, 1, 10, 1},
		{100, 1000, 8, 8},
		{4, 0, 10, 1},
	}
	for _, c := range cases {
		if got := hashWorkers(c.workers, c.blocks, c.conns); got != c.want {
			t.Fatalf("hashWorkers(%d, %d, %d) = %d, want %d", c.workers, c.blocks, c.conns, got, c.want)
		}
	}
}
