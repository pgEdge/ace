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

// TestCanAnalyzeTable checks the ANALYZE privilege check against the server:
// a role that does not own the table is refused, although ANALYZE as that
// role gives no error, and the owner of the table is allowed.
func TestCanAnalyzeTable(t *testing.T) {
	pool := rangesTestPool(t)
	ctx := context.Background()
	const role = "ace_analyze_test_role"

	for _, sql := range []string{
		`DROP ROLE IF EXISTS ` + role,
		`CREATE ROLE ` + role + ` NOLOGIN`,
		`GRANT USAGE ON SCHEMA ace_ranges_test TO ` + role,
		`CREATE TABLE ace_ranges_test.t (i int PRIMARY KEY)`,
	} {
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	t.Cleanup(func() {
		for _, sql := range []string{`DROP OWNED BY ` + role, `DROP ROLE ` + role} {
			if _, err := pool.Exec(context.Background(), sql); err != nil {
				t.Errorf("%s: %v", sql, err)
			}
		}
	})

	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := conn.Exec(context.Background(), `RESET ROLE`); err != nil {
			t.Errorf("RESET ROLE: %v", err)
		}
		conn.Release()
	}()

	check := func(want bool) {
		t.Helper()
		got, err := CanAnalyzeTable(ctx, conn, "ace_ranges_test", "t")
		if err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Errorf("CanAnalyzeTable = %v, want %v", got, want)
		}
	}
	exec := func(sql string) {
		t.Helper()
		if _, err := conn.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}

	// The role of the test may analyze every table.
	check(true)

	exec(`SET ROLE ` + role)
	check(false)
	if err := AnalyzeTable(ctx, conn, "ace_ranges_test", "t"); err != nil {
		t.Errorf("ANALYZE without the privilege: %v; the server is expected to skip the table without an error", err)
	}
	exec(`RESET ROLE`)

	exec(`ALTER TABLE ace_ranges_test.t OWNER TO ` + role)
	exec(`SET ROLE ` + role)
	check(true)
	exec(`RESET ROLE`)
}
