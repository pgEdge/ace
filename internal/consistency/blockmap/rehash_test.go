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
)

// TestStepLimitAfterError checks that the blocks that a step looked at
// before an error of a table count against the limit of the step. With a
// limit of three, the first table looks at two blocks and fails on the
// third, so the second table may look at no block in the same step, and
// the next step goes on in the first table after the failed block.
func TestStepLimitAfterError(t *testing.T) {
	n := &node{
		nodeState: &nodeState{name: "n1"},
		tables:    map[string]*tableInfo{"s.a": {}, "s.b": {}},
	}
	r := newRehasher(n, 3, 0, nil)
	got := map[*tableInfo]int{}
	r.dirty = func(ctx context.Context, info *tableInfo, pos blockPos, limit int) (blockPos, int, int, error) {
		got[info] = limit
		if info == n.tables["s.a"] {
			return blockPos{set: true, start: []string{"c"}}, 3, 0, errors.New("hash failed")
		}
		return pos, 0, 0, nil
	}
	r.step(context.Background())
	if got[n.tables["s.a"]] != 3 {
		t.Fatalf("limit of the first table = %d, want 3", got[n.tables["s.a"]])
	}
	if limit, ok := got[n.tables["s.b"]]; ok {
		t.Fatalf("second table got a limit of %d after the first one used the limit", limit)
	}
	if r.tbl != 0 || !r.pos.set || !reflect.DeepEqual(r.pos.start, []string{"c"}) {
		t.Fatalf("next place = table %d, %v; want table 0 after the failed block", r.tbl, r.pos)
	}
}

// TestStepGoesOnAfterEarlyError checks that a table that fails before it
// looks at a block leaves the whole limit to the next table.
func TestStepGoesOnAfterEarlyError(t *testing.T) {
	n := &node{
		nodeState: &nodeState{name: "n1"},
		tables:    map[string]*tableInfo{"s.a": {}, "s.b": {}},
	}
	r := newRehasher(n, 3, 0, nil)
	got := map[*tableInfo]int{}
	r.dirty = func(ctx context.Context, info *tableInfo, pos blockPos, limit int) (blockPos, int, int, error) {
		got[info] = limit
		if info == n.tables["s.a"] {
			return pos, 0, 0, errors.New("read failed")
		}
		return pos, 0, 0, nil
	}
	r.step(context.Background())
	if got[n.tables["s.b"]] != 3 {
		t.Fatalf("limit of the second table = %d, want 3", got[n.tables["s.b"]])
	}
}

// TestStepGoesOnAfterFailedBlock checks that a step goes on after a block
// that it could not hash, in the same table, so that one block does not
// stop the work on the blocks after it.
func TestStepGoesOnAfterFailedBlock(t *testing.T) {
	n := &node{
		nodeState: &nodeState{name: "n1"},
		tables:    map[string]*tableInfo{"s.a": {}, "s.b": {}},
	}
	r := newRehasher(n, 5, 0, nil)
	var calls []blockPos
	r.dirty = func(ctx context.Context, info *tableInfo, pos blockPos, limit int) (blockPos, int, int, error) {
		if info != n.tables["s.a"] {
			return pos, 0, 0, nil
		}
		calls = append(calls, pos)
		if !pos.set {
			return blockPos{set: true, start: []string{"b"}}, 2, 0, errors.New("hash failed")
		}
		return blockPos{set: true, start: []string{"d"}}, 2, 0, nil
	}
	r.step(context.Background())
	if len(calls) != 2 || calls[1].set != true || !reflect.DeepEqual(calls[1].start, []string{"b"}) {
		t.Fatalf("calls for the first table = %v, want a second call after the failed block", calls)
	}
}
