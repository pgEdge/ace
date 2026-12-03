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

package queries

import (
	"context"
	"testing"
)

// With a case-insensitive key collation, 'b' and 'B' are one key, so a leaf
// that ends at 'b' and a leaf that starts at 'B' follow each other. The bound
// columns of a tree have the collation of the key, and the check must compare
// the bounds in it, also for the end of the leaf before, or it rejects such
// leaves. With bound columns in the default collation the same leaves have a
// gap, and the check reports the leaf after the gap.
func TestFindLeafOutOfOrderUsesKeyCollation(t *testing.T) {
	pool := rangesTestPool(t)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `CREATE COLLATION ace_ranges_test.ci
		(provider = icu, locale = 'und-u-ks-level2', deterministic = false)`); err != nil {
		t.Skipf("the server cannot create a nondeterministic collation: %v", err)
	}
	for _, sql := range []string{
		`CREATE TYPE ace_ranges_test.kt AS (a int, b text)`,
		`CREATE TYPE ace_ranges_test.kt_ci AS (a int, b text COLLATE ace_ranges_test.ci)`,
		`CREATE TABLE ace_ranges_test.simple (node_level int, node_position bigint,
			range_start text, range_end text)`,
		`CREATE TABLE ace_ranges_test.simple_ci (node_level int, node_position bigint,
			range_start text COLLATE ace_ranges_test.ci, range_end text COLLATE ace_ranges_test.ci)`,
		`CREATE TABLE ace_ranges_test.composite (node_level int, node_position bigint,
			range_start ace_ranges_test.kt, range_end ace_ranges_test.kt)`,
		`CREATE TABLE ace_ranges_test.composite_ci (node_level int, node_position bigint,
			range_start ace_ranges_test.kt_ci, range_end ace_ranges_test.kt_ci)`,
	} {
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	for _, table := range []string{"simple", "simple_ci"} {
		sql := `INSERT INTO ace_ranges_test.` + table + ` VALUES
			(0, 0, 'a', 'b'), (0, 1, 'B', 'c'), (0, 2, 'c', NULL)`
		if _, err := pool.Exec(ctx, sql); err != nil { // nosemgrep
			t.Fatalf("%s: %v", sql, err)
		}
	}
	for _, table := range []string{"composite", "composite_ci"} {
		sql := `INSERT INTO ace_ranges_test.` + table + ` VALUES
			(0, 0, '(1,a)', '(1,b)'), (0, 1, '(1,B)', NULL)`
		if _, err := pool.Exec(ctx, sql); err != nil { // nosemgrep
			t.Fatalf("%s: %v", sql, err)
		}
	}

	for _, tc := range []struct {
		table string
		found bool
		pos   int64
	}{
		{"simple_ci", false, 0},
		{"simple", true, 1},
		{"composite_ci", false, 0},
		{"composite", true, 1},
	} {
		t.Run(tc.table, func(t *testing.T) {
			pos, found, err := FindLeafOutOfOrder(ctx, pool, "ace_ranges_test."+tc.table)
			if err != nil {
				t.Fatal(err)
			}
			if found != tc.found || pos != tc.pos {
				t.Errorf("got found=%v pos=%d, want found=%v pos=%d", found, pos, tc.found, tc.pos)
			}
		})
	}
}
