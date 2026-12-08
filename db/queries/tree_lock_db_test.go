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
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// treeLockTestMinConns is the number of connections that a test of the
// tree locks can hold at the same time: three open transactions and one
// query that counts the waiting lock requests.
const treeLockTestMinConns = 4

// treeLockTestPool returns a pool for the tests of the tree locks, with two
// tables that stand for tree tables. They need a PostgreSQL server: set
// ACE_TEST_DSN to a connection string of a role that can create a schema.
// The pool has enough connections for all sessions of a test, so a small
// pool_max_conns in ACE_TEST_DSN cannot make a test wait for a free
// connection forever.
func treeLockTestPool(t *testing.T) (*pgxpool.Pool, string, string) {
	t.Helper()
	dsn := os.Getenv("ACE_TEST_DSN")
	if dsn == "" {
		t.Skip("ACE_TEST_DSN is not set")
	}
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.MaxConns < treeLockTestMinConns {
		cfg.MaxConns = treeLockTestMinConns
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	for _, sql := range []string{
		`DROP SCHEMA IF EXISTS ace_tree_lock_test CASCADE`,
		`CREATE SCHEMA ace_tree_lock_test`,
		`CREATE TABLE ace_tree_lock_test."Tree A" (id int)`,
		`CREATE TABLE ace_tree_lock_test.tree_b (id int)`,
	} {
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	t.Cleanup(func() {
		if _, err := pool.Exec(context.Background(), `DROP SCHEMA IF EXISTS ace_tree_lock_test CASCADE`); err != nil {
			t.Errorf("drop schema ace_tree_lock_test: %v", err)
		}
	})
	treeA := pgx.Identifier{"ace_tree_lock_test", "Tree A"}.Sanitize()
	treeB := pgx.Identifier{"ace_tree_lock_test", "tree_b"}.Sanitize()
	return pool, treeA, treeB
}

// beginTx begins a transaction on its own connection of pool. The cleanup
// rolls it back if the test did not end it.
func beginTx(t *testing.T, pool *pgxpool.Pool) pgx.Tx {
	t.Helper()
	tx, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	return tx
}

// startLock runs lock in a new goroutine and returns a channel that gets
// its result. The cleanup cancels the context of lock and waits until the
// goroutine ends. Call it after the transaction that lock uses has begun:
// cleanups run in reverse order, so a failed test does not roll back the
// transaction while the goroutine still uses it.
func startLock(t *testing.T, lock func(ctx context.Context) error) <-chan error {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		done <- lock(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-ended
	})
	return done
}

// waitLockWaiters waits until n requests for the lock of the tree table tree
// wait. It counts only the requests in the database of pool, so the locks
// of other databases on the same server do not change the count.
func waitLockWaiters(t *testing.T, pool *pgxpool.Pool, tree string, n int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	for {
		var waiting int
		// An advisory lock with two int4 keys has objsubid 2.
		err := pool.QueryRow(ctx,
			`SELECT count(*) FROM pg_locks
			 WHERE locktype = 'advisory' AND NOT granted
			   AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
			   AND classid = $1::int4::oid AND objid = $2::regclass::oid AND objsubid = 2`,
			TreeLockClass, tree).Scan(&waiting)
		if err != nil {
			t.Fatalf("count the waiting requests for a tree lock: %v", err)
		}
		if waiting == n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d requests for a tree lock wait, want %d", waiting, n)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestTreeLockKeyOfLargeOID checks that the key of the lock takes an OID
// above the largest int4 value without an error.
func TestTreeLockKeyOfLargeOID(t *testing.T) {
	pool, _, _ := treeLockTestPool(t)
	var key int32
	if err := pool.QueryRow(context.Background(), `SELECT 4000000000::oid::int4`).Scan(&key); err != nil {
		t.Fatal(err)
	}
	if key != -294967296 {
		t.Fatalf("key of OID 4000000000 is %d, want -294967296", key)
	}
}

// TestLockTreesSharedWaitsForLockTree checks that a shared lock waits for
// the exclusive lock of the same tree and not for the lock of another tree.
func TestLockTreesSharedWaitsForLockTree(t *testing.T) {
	pool, treeA, treeB := treeLockTestPool(t)
	ctx := context.Background()

	writer := beginTx(t, pool)
	if err := LockTree(ctx, writer, treeA); err != nil {
		t.Fatal(err)
	}

	// The lock of another tree must not wait. The deadline makes a wait
	// fail the test here, and the cleanups then release the lock of treeA.
	other := beginTx(t, pool)
	otherCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := LockTreesShared(otherCtx, other, []string{treeB}); err != nil {
		t.Fatalf("lock of another tree: %v", err)
	}

	cdc := beginTx(t, pool)
	done := startLock(t, func(ctx context.Context) error {
		return LockTreesShared(ctx, cdc, []string{treeB, treeA})
	})
	waitLockWaiters(t, pool, treeA, 1)
	select {
	case err := <-done:
		t.Fatalf("shared lock did not wait for the exclusive lock: %v", err)
	default:
	}

	if err := writer.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("shared lock still waits after the commit of the exclusive lock")
	}
}

// TestLockTreeWaitsForShared checks that the exclusive lock waits for a
// shared lock of the same tree.
func TestLockTreeWaitsForShared(t *testing.T) {
	pool, treeA, _ := treeLockTestPool(t)
	ctx := context.Background()

	cdc := beginTx(t, pool)
	if err := LockTreesShared(ctx, cdc, []string{treeA}); err != nil {
		t.Fatal(err)
	}

	writer := beginTx(t, pool)
	done := startLock(t, func(ctx context.Context) error {
		return LockTree(ctx, writer, treeA)
	})
	waitLockWaiters(t, pool, treeA, 1)

	if err := cdc.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("exclusive lock still waits after the commit of the shared lock")
	}
}
