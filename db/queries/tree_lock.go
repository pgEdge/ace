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
	"fmt"

	"github.com/jackc/pgx/v5"
)

// TreeLockClass is the first key of the advisory lock of a tree table. The
// second key is the OID of the tree table. Other ACE locks do not use this
// first key.
const TreeLockClass int32 = 0x41434554

// The lock of a tree is a transaction lock, so it goes away with the
// transaction whose writes it protects. A transaction that writes the leaf
// hashes, the parents or the leaf positions of a tree holds it in exclusive
// mode. A transaction that only marks leaves dirty and adds to their
// counters holds it in shared mode. The cast of the OID to int4 keeps its
// bits, so an OID above the largest int4 value gives a negative key and no
// error.
const (
	lockTreeSQL = `SELECT pg_advisory_xact_lock($1, $2::regclass::oid::int4)`

	lockTreesSharedSQL = `
		SELECT pg_advisory_xact_lock_shared($1, t::regclass::oid::int4)
		FROM unnest($2::text[]) WITH ORDINALITY AS u(t, i)
		ORDER BY i`

	tryLockTreesSharedSQL = `
		SELECT i, pg_try_advisory_xact_lock_shared($1, t::regclass::oid::int4), t::regclass::oid
		FROM unnest($2::text[]) WITH ORDINALITY AS u(t, i)
		ORDER BY i`
)

// LockTree takes the lock of the tree table mtreeTable in exclusive mode
// for the transaction of db. It waits while another transaction holds the
// lock in any mode. It must be the first statement of the transaction that
// touches the tree, so that each next statement of a READ COMMITTED
// transaction sees every change that the holders of the lock made. It also
// keeps the writer and the apply of CDC free of deadlocks: the writer holds
// no lock of the tree while it waits, and the apply takes the lock before
// it changes the tree.
func LockTree(ctx context.Context, db DBQuerier, mtreeTable string) error {
	if _, err := db.Exec(ctx, lockTreeSQL, TreeLockClass, mtreeTable); err != nil {
		return fmt.Errorf("failed to lock the tree %s: %w", mtreeTable, err)
	}
	return nil
}

// LockTreesSharedSQL returns the statement that takes the lock of each tree
// table in shared mode and waits for it, for a caller that sends it with
// others in one batch. Its parameters are TreeLockClass and the names of the
// tree tables as one text[] value.
func LockTreesSharedSQL() string {
	return lockTreesSharedSQL
}

// LockTreesShared takes the lock of each tree table of mtreeTables in shared
// mode for the transaction of db. It waits while another transaction holds
// the lock of a tree in exclusive mode.
func LockTreesShared(ctx context.Context, db DBQuerier, mtreeTables []string) error {
	if len(mtreeTables) == 0 {
		return nil
	}
	if _, err := db.Exec(ctx, lockTreesSharedSQL, TreeLockClass, mtreeTables); err != nil {
		return fmt.Errorf("failed to lock the trees: %w", err)
	}
	return nil
}

// TryLockTreesSharedSQL returns the statement that tries to take the lock of
// each tree table in shared mode without a wait, for a caller that sends it
// with others in one batch. Its parameters are TreeLockClass and the names
// of the tree tables as one text[] value. It returns one row for each tree:
// its number from 1, whether the lock was taken, and the OID of the tree
// table.
func TryLockTreesSharedSQL() string {
	return tryLockTreesSharedSQL
}

// TryLockTreesShared tries to take the lock of each tree table of
// mtreeTables in shared mode for the transaction of db, and does not wait.
// It returns, in the order of mtreeTables, whether it took the lock of the
// tree and the OID of the tree table. It does not take the lock while
// another transaction holds it in exclusive mode or waits for it in
// exclusive mode.
func TryLockTreesShared(ctx context.Context, db DBQuerier, mtreeTables []string) ([]bool, []uint32, error) {
	if len(mtreeTables) == 0 {
		return nil, nil, nil
	}
	rows, err := db.Query(ctx, tryLockTreesSharedSQL, TreeLockClass, mtreeTables)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to try the locks of the trees: %w", err)
	}
	return ReadTreeLocks(rows, len(mtreeTables))
}

// ReadTreeLocks reads the rows of the statement that tries the shared locks
// of n trees, and closes them. It returns, in the order of the trees,
// whether the lock was taken and the OID of the tree table, and an error
// when a tree has no row.
func ReadTreeLocks(rows pgx.Rows, n int) ([]bool, []uint32, error) {
	defer rows.Close()
	locked := make([]bool, n)
	oids := make([]uint32, n)
	got := 0
	for rows.Next() {
		var i int64
		var ok bool
		var oid uint32
		if err := rows.Scan(&i, &ok, &oid); err != nil {
			return nil, nil, fmt.Errorf("failed to read the locks of the trees: %w", err)
		}
		if i < 1 || i > int64(n) {
			return nil, nil, fmt.Errorf("lock of tree %d of %d", i, n)
		}
		locked[i-1] = ok
		oids[i-1] = oid
		got++
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("failed to try the locks of the trees: %w", err)
	}
	if got != n {
		return nil, nil, fmt.Errorf("got the locks of %d trees of %d", got, n)
	}
	return locked, oids, nil
}

// RelationExists reports whether a relation with the OID oid exists. It
// reads pg_class with the snapshot of the statement, so in a READ COMMITTED
// transaction it sees a drop that another transaction committed after the
// first lookup of the name in this transaction.
func RelationExists(ctx context.Context, db DBQuerier, oid uint32) (bool, error) {
	var exists bool
	if err := db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_class WHERE oid = $1)`, oid).Scan(&exists); err != nil {
		return false, fmt.Errorf("failed to look up the relation %d: %w", oid, err)
	}
	return exists, nil
}

// TreeOID returns the OID of the tree table mtreeTable, and false when no
// table has this name.
func TreeOID(ctx context.Context, db DBQuerier, mtreeTable string) (uint32, bool, error) {
	var oid *uint32
	if err := db.QueryRow(ctx, `SELECT to_regclass($1)::oid`, mtreeTable).Scan(&oid); err != nil {
		return 0, false, fmt.Errorf("failed to find the tree %s: %w", mtreeTable, err)
	}
	if oid == nil {
		return 0, false, nil
	}
	return *oid, true, nil
}
