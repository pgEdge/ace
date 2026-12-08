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
