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
	"os"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TestReadNodeTableAfterRename checks that the oid and the definition of a
// table come from one snapshot. Two tables swap their names after the
// transaction of the read has its snapshot. The read must give the oid and
// the columns of the table that had the name in this snapshot, not the oid
// of one table and the columns of the other. The test needs a PostgreSQL
// server: set ACE_TEST_DSN to a connection string of a role that can create
// a schema.
func TestReadNodeTableAfterRename(t *testing.T) {
	dsn := os.Getenv("ACE_TEST_DSN")
	if dsn == "" {
		t.Skip("ACE_TEST_DSN is not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	const schema = "ace_blockmap_rename_test"
	drop := `DROP SCHEMA IF EXISTS ` + schema + ` CASCADE`
	// Table b differs from table a in each part that is read by oid: the
	// type of the key, the persistence and a column of an array type. A
	// read that finds b in place of a gives other values or an error.
	for _, sql := range []string{
		drop,
		`CREATE SCHEMA ` + schema,
		`CREATE TABLE ` + schema + `.a (id int PRIMARY KEY, x int)`,
		`CREATE UNLOGGED TABLE ` + schema + `.b (id bigint PRIMARY KEY, y text[], z int)`,
		`CREATE TABLE ` + schema + `.other (id int)`,
	} {
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	t.Cleanup(func() {
		if _, err := pool.Exec(context.Background(), drop); err != nil {
			t.Errorf("%s: %v", drop, err)
		}
	})
	var oidA uint32
	if err := pool.QueryRow(ctx, `SELECT '`+schema+`.a'::regclass::oid`).Scan(&oidA); err != nil {
		t.Fatal(err)
	}

	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	// The first query gives the transaction its snapshot.
	if _, err := tx.Exec(ctx, `SELECT 1`); err != nil {
		t.Fatal(err)
	}
	err = pgx.BeginFunc(ctx, pool, func(swap pgx.Tx) error {
		for _, sql := range []string{
			`ALTER TABLE ` + schema + `.a RENAME TO tmp`,
			`ALTER TABLE ` + schema + `.b RENAME TO a`,
			`ALTER TABLE ` + schema + `.tmp RENAME TO b`,
		} {
			if _, err := swap.Exec(ctx, sql); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// A query of another table makes the session of the read accept the
	// catalog changes of the swap, so a cast of a name to regclass in this
	// session would now see the new names.
	if _, err := tx.Exec(ctx, `SELECT count(*) FROM `+schema+`.other`); err != nil {
		t.Fatal(err)
	}

	nt, err := readNodeTable(ctx, tx, schema, "a")
	if err != nil {
		t.Fatal(err)
	}
	if nt.oid != oidA {
		t.Errorf("oid is %d, want %d, the oid of the table named a in the snapshot", nt.oid, oidA)
	}
	if got, want := slices.Sorted(slices.Values(nt.cols)), []string{"id", "x"}; !slices.Equal(got, want) {
		t.Errorf("columns are %v, want %v", got, want)
	}
	if got, want := nt.keyCols, []keyColumn{{name: "id", typ: "integer"}}; !slices.Equal(got, want) {
		t.Errorf("key columns are %v, want %v", got, want)
	}
	if len(nt.notBase) != 0 {
		t.Errorf("columns not of a base type are %v, want none", nt.notBase)
	}
}
