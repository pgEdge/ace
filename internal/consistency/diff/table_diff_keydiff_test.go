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

package diff

import (
	"testing"
)

// The rows of all node pairs count against one max_diff_rows limit. The
// limit is reached when the count gets to it, and a block that was in work
// at that moment still adds its rows to the count.
func TestCountDiffRowsSharedLimit(t *testing.T) {
	task := &TableDiffTask{TableDiffOptions: TableDiffOptions{MaxDiffRows: 3}}

	task.countDiffRows(2)
	if task.diffLimitReached() {
		t.Fatal("limit reached after 2 of 3 rows")
	}
	task.countDiffRows(2)
	if !task.diffLimitReached() {
		t.Fatal("limit not reached after 4 of 3 rows")
	}
	task.countDiffRows(1)
	if got := task.diffRows.Load(); got != 5 {
		t.Fatalf("diffRows = %d, want 5", got)
	}

	noLimit := &TableDiffTask{}
	noLimit.countDiffRows(10)
	if noLimit.diffLimitReached() {
		t.Fatal("limit reached with max_diff_rows = 0")
	}
}
