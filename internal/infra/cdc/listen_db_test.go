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

package cdc

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/db/queries"
)

// lockWaitTestMinConns is the number of connections that a test of the
// wait for a tree lock can hold at the same time: the transaction that
// holds the lock, the transaction that waits for it and one query that
// looks for the waiting backend.
const lockWaitTestMinConns = 3

// lockWaitTestPool returns a pool and a table that stands for a tree table.
// It needs a PostgreSQL server: set ACE_TEST_DSN to a connection string of
// a role that can create a schema. The pool has enough connections for all
// sessions of a test, so a small pool_max_conns in ACE_TEST_DSN cannot make
// a test wait for a free connection forever.
func lockWaitTestPool(t *testing.T) (*pgxpool.Pool, string) {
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
	if cfg.MaxConns < lockWaitTestMinConns {
		cfg.MaxConns = lockWaitTestMinConns
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	for _, sql := range []string{
		`DROP SCHEMA IF EXISTS ace_cdc_lock_wait_test CASCADE`,
		`CREATE SCHEMA ace_cdc_lock_wait_test`,
		`CREATE TABLE ace_cdc_lock_wait_test.tree (id int)`,
	} {
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	if err := queries.CreateSpoolMarkTable(ctx, pool, "ace_cdc_lock_wait_test"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := pool.Exec(context.Background(), `DROP SCHEMA IF EXISTS ace_cdc_lock_wait_test CASCADE`); err != nil {
			t.Errorf("drop schema ace_cdc_lock_wait_test: %v", err)
		}
	})
	return pool, pgx.Identifier{"ace_cdc_lock_wait_test", "tree"}.Sanitize()
}

// waitForBackend waits until a backend of the database of pool runs a query
// with the text query and the wait event type eventType.
func waitForBackend(t *testing.T, pool *pgxpool.Pool, query, eventType string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	for {
		var n int
		err := pool.QueryRow(ctx,
			`SELECT count(*) FROM pg_stat_activity
			 WHERE datname = current_database() AND pid <> pg_backend_pid()
			   AND state = 'active' AND query = $1 AND wait_event_type = $2`,
			query, eventType).Scan(&n)
		if err != nil {
			t.Fatalf("look for a backend that runs %q: %v", query, err)
		}
		if n > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no backend runs %q with wait event type %s", query, eventType)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// treeRows returns the number of rows of tree.
func treeRows(t *testing.T, pool *pgxpool.Pool, tree string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM `+tree).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// TestSendTreeBatchWaitStopsWhileWaiting checks that a cancel of the lock
// context ends the wait for the lock of a tree that a command holds, and
// that the work of the transaction is not applied.
func TestSendTreeBatchWaitStopsWhileWaiting(t *testing.T) {
	pool, tree := lockWaitTestPool(t)
	ctx := context.Background()

	writer, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = writer.Rollback(ctx) }()
	if err := queries.LockTree(ctx, writer, tree); err != nil {
		t.Fatal(err)
	}

	oid, found, err := queries.TreeOID(ctx, pool, tree)
	if err != nil || !found {
		t.Fatalf("OID of %s: found %v, %v", tree, found, err)
	}
	works := []*treeWork{{
		tree:  tree,
		stmts: []treeStatement{{sql: `INSERT INTO ` + tree + ` VALUES (1)`, failure: "insert"}},
	}}
	lockCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	workCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		done <- sendTreeBatchWait(lockCtx, workCtx, pool, works)
	}()
	// The worker must end before the schema is dropped, also when the
	// test fails while the worker still runs.
	t.Cleanup(func() {
		stop()
		<-finished
	})
	waitForTreeLockWaiter(t, pool, oid)
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("the cancelled wait returned no error")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("a cancel did not end the wait for the lock of the tree")
	}
	if err := writer.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if n := treeRows(t, pool, tree); n != 0 {
		t.Fatalf("the tree has %d rows after a cancelled wait, want 0", n)
	}
}

// TestSendTreeBatchWaitAppliesAfterLock checks that a cancel of the lock
// context after the locks are taken does not stop the transaction.
func TestSendTreeBatchWaitAppliesAfterLock(t *testing.T) {
	pool, tree := lockWaitTestPool(t)
	ctx := context.Background()

	// The blocker holds a table lock that the insert needs, so the insert
	// waits after the transaction has taken the locks of the trees, and the
	// cancel comes while the work is not done yet.
	blocker, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = blocker.Rollback(ctx) }()
	if _, err := blocker.Exec(ctx, `LOCK TABLE `+tree+` IN SHARE MODE`); err != nil {
		t.Fatal(err)
	}

	oid, found, err := queries.TreeOID(ctx, pool, tree)
	if err != nil || !found {
		t.Fatalf("OID of %s: found %v, %v", tree, found, err)
	}
	insert := `INSERT INTO ` + tree + ` VALUES (1)`
	works := []*treeWork{{
		tree:  tree,
		stmts: []treeStatement{{sql: insert, failure: "insert"}},
	}}
	lockCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	workCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		done <- sendTreeBatchWait(lockCtx, workCtx, pool, works)
	}()
	// The worker must end before the schema is dropped, also when the
	// test fails while the worker still runs.
	t.Cleanup(func() {
		stop()
		<-finished
	})
	waitForBackend(t, pool, insert, "Lock")
	// The insert runs in the transaction that holds the shared lock of the
	// tree, so the lock covers the work and not only its start.
	var holders int
	if err := pool.QueryRow(ctx,
		`SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
		 WHERE a.query = $1 AND l.locktype = 'advisory' AND l.granted AND l.mode = 'ShareLock'
		   AND l.classid = $2::int4::oid AND l.objid = $3::oid AND l.objsubid = 2`,
		insert, queries.TreeLockClass, oid).Scan(&holders); err != nil {
		t.Fatal(err)
	}
	if holders != 1 {
		t.Fatalf("%d backends run the insert and hold the shared lock of the tree, want 1", holders)
	}
	cancel()
	if err := blocker.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("the transaction stopped after a cancel of the lock context: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the transaction did not end after the table lock was released")
	}
	if n := treeRows(t, pool, tree); n != 1 {
		t.Fatalf("the tree has %d rows, want 1", n)
	}
}

// TestSpoolReplayWithoutPrimaryKey checks that the replay of a spool file of
// a table that has no primary key marks all leaves of its tree dirty
// and removes the file. The slot has confirmed the changes of the file, so
// a leaf that keeps its hash would miss them.
func TestSpoolReplayWithoutPrimaryKey(t *testing.T) {
	pool, _ := lockWaitTestPool(t)
	ctx := context.Background()
	const schema = "ace_cdc_lock_wait_test"

	sp, err := openSpool(t.TempDir(), testSource, schema, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sp.close)
	tree := sp.treeOf(schema, "t")
	for _, sql := range []string{
		`CREATE TABLE ` + schema + `.t (id int)`,
		`CREATE TABLE ` + tree + ` (node_level int, dirty bool)`,
		`INSERT INTO ` + tree + ` VALUES (0, false), (0, false), (1, false)`,
	} {
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	oid, found, err := queries.TreeOID(ctx, pool, tree)
	if err != nil || !found {
		t.Fatalf("OID of %s: found %v, %v", tree, found, err)
	}
	changes := []queries.MtreeKeyChange{{Op: queries.MtreeOpInsert, Key: []string{"1"}}}
	if err := addTrees(t, sp, []spoolTree{{ref: tableRef{schema: schema, table: "t"}, oid: oid, changes: changes}}); err != nil {
		t.Fatal(err)
	}
	path := sp.files[tree].path

	if err := sp.replay(ctx, ctx, pool, true); err != nil {
		t.Fatalf("replay: %v", err)
	}
	if sp.pending() {
		t.Fatal("the spool still has the file after the replay")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("the spool file %s is still on disk: %v", path, err)
	}
	var dirty, clean int
	if err := pool.QueryRow(ctx,
		`SELECT count(*) FILTER (WHERE node_level = 0 AND dirty),
		        count(*) FILTER (WHERE node_level = 0 AND NOT dirty)
		 FROM `+tree).Scan(&dirty, &clean); err != nil {
		t.Fatal(err)
	}
	if dirty != 2 || clean != 0 {
		t.Fatalf("the tree has %d dirty and %d clean leaves, want 2 and 0", dirty, clean)
	}
}

// TestSpoolReplayTreeBuiltWhileWaiting checks that a replay that waits for
// the lock of a tree reads the OID of the tree again under the lock: a tree
// built again while the replay waits gets none of the changes of the file,
// and the file is removed.
func TestSpoolReplayTreeBuiltWhileWaiting(t *testing.T) {
	pool, _ := lockWaitTestPool(t)
	ctx := context.Background()
	const schema = "ace_cdc_lock_wait_test"

	sp, err := openSpool(t.TempDir(), testSource, schema, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sp.close)
	tree := sp.treeOf(schema, "t")
	// The table has no primary key, so a replay that reaches the tree marks
	// all its leaves dirty, and the test can see it.
	for _, sql := range []string{
		`CREATE TABLE ` + schema + `.t (id int)`,
		`CREATE TABLE ` + tree + ` (node_level int, dirty bool)`,
	} {
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	oid, found, err := queries.TreeOID(ctx, pool, tree)
	if err != nil || !found {
		t.Fatalf("OID of %s: found %v, %v", tree, found, err)
	}
	changes := []queries.MtreeKeyChange{{Op: queries.MtreeOpInsert, Key: []string{"1"}}}
	if err := addTrees(t, sp, []spoolTree{{ref: tableRef{schema: schema, table: "t"}, oid: oid, changes: changes}}); err != nil {
		t.Fatal(err)
	}
	path := sp.files[tree].path

	holder, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Rollback(ctx) }()
	if err := queries.LockTree(ctx, holder, tree); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	finished := make(chan struct{})
	replayCtx, cancelReplay := context.WithCancel(ctx)
	go func() {
		defer close(finished)
		done <- sp.replay(replayCtx, replayCtx, pool, true)
	}()
	// On a failure below, this cleanup runs before the spool is closed. It
	// cancels the replay, so a database call that still waits ends with an
	// error and the replay stops. It then rolls back the holder and waits
	// for the replay to end. After a success the replay has already ended,
	// and the cancel has no effect.
	t.Cleanup(func() {
		cancelReplay()
		_ = holder.Rollback(ctx)
		<-finished
	})
	waitForTreeLockWaiter(t, pool, oid)

	// The tree is built again while the replay waits for its lock.
	for _, sql := range []string{
		`DROP TABLE ` + tree,
		`CREATE TABLE ` + tree + ` (node_level int, dirty bool)`,
		`INSERT INTO ` + tree + ` VALUES (0, false), (0, false), (1, false)`,
	} {
		if _, err := holder.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	if err := holder.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("replay: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the replay did not end after the lock was released")
	}

	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("the spool file %s is still on disk: %v", path, err)
	}
	var dirty int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM `+tree+` WHERE dirty`).Scan(&dirty); err != nil {
		t.Fatal(err)
	}
	if dirty != 0 {
		t.Fatalf("the tree built again has %d dirty leaves, want 0", dirty)
	}
}

// waitForTreeLockWaiter waits until a backend of the database of pool waits
// for the lock of the tree table with the OID oid. Other tests can wait for
// other advisory locks in the same database, so only this lock counts.
func waitForTreeLockWaiter(t *testing.T, pool *pgxpool.Pool, oid uint32) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	for {
		var n int
		// An advisory lock with two int4 keys has objsubid 2.
		err := pool.QueryRow(ctx,
			`SELECT count(*) FROM pg_locks l JOIN pg_database d ON d.oid = l.database
			 WHERE d.datname = current_database() AND l.locktype = 'advisory' AND NOT l.granted
			   AND l.classid = $1::int4::oid AND l.objid = $2::oid AND l.objsubid = 2`,
			queries.TreeLockClass, oid).Scan(&n)
		if err != nil {
			t.Fatalf("look for a backend that waits for the lock of a tree: %v", err)
		}
		if n > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("no backend waits for the lock of the tree")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// markTestTree creates in the schema of the test pool the table t with no
// primary key and a stand-in of its tree with two leaves and one parent, and
// returns the quoted name of the tree and its OID. A table with no primary
// key makes a replay mark all leaves of the tree dirty, so a test can see
// that the replay reached the tree.
func markTestTree(t *testing.T, pool *pgxpool.Pool, sp *spool) (string, uint32) {
	t.Helper()
	ctx := context.Background()
	tree := sp.treeOf(sp.mtreeSchema, "t")
	for _, sql := range []string{
		`CREATE TABLE ` + sp.mtreeSchema + `.t (id int)`,
		`CREATE TABLE ` + tree + ` (node_level int, dirty bool)`,
		`INSERT INTO ` + tree + ` VALUES (0, false), (0, false), (1, false)`,
	} {
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	oid, found, err := queries.TreeOID(ctx, pool, tree)
	if err != nil || !found {
		t.Fatalf("OID of %s: found %v, %v", tree, found, err)
	}
	return tree, oid
}

// dirtyLeaves returns the number of dirty leaves of tree.
func dirtyLeaves(t *testing.T, pool *pgxpool.Pool, tree string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM `+tree+` WHERE node_level = 0 AND dirty`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// spoolMarks returns the marks of the slot of sp.
func spoolMarks(t *testing.T, pool *pgxpool.Pool, sp *spool) []queries.SpoolMark {
	t.Helper()
	marks, err := queries.GetSpoolMarks(context.Background(), pool, sp.mtreeSchema, sp.source.slot)
	if err != nil {
		t.Fatal(err)
	}
	return marks
}

// TestSendTreeBatchTryAddsSpoolMark checks that the apply transaction adds
// the mark of a tree whose lock it does not get, that a later apply writes
// the mark of the same file again after a command on another host removed
// it, and that the replay of the file of the tree removes the mark.
func TestSendTreeBatchTryAddsSpoolMark(t *testing.T) {
	pool, _ := lockWaitTestPool(t)
	ctx := context.Background()
	sp, err := openSpool(t.TempDir(), testSource, "ace_cdc_lock_wait_test", 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sp.close)
	tree, oid := markTestTree(t, pool, sp)

	holder, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Rollback(ctx) }()
	if err := queries.LockTree(ctx, holder, tree); err != nil {
		t.Fatal(err)
	}
	changes := []queries.MtreeKeyChange{{Op: queries.MtreeOpInsert, Key: []string{"1"}}}
	works := []*treeWork{{ref: tableRef{schema: sp.mtreeSchema, table: "t"}, tree: tree, changes: changes}}
	locked, oids, err := sendTreeBatchTry(ctx, pool, works, sp)
	if err != nil {
		t.Fatal(err)
	}
	if locked[0] {
		t.Fatal("the try took the lock that another transaction holds")
	}
	marks := spoolMarks(t, pool, sp)
	if len(marks) != 1 || marks[0].Tree != tree || marks[0].OID != oid || marks[0].Dir != sp.dir || marks[0].Host != sp.host {
		t.Fatalf("marks %+v, want one mark of %s with OID %d", marks, tree, oid)
	}
	if err := sp.add([]spoolTree{{ref: works[0].ref, oid: oids[0], changes: changes}}); err != nil {
		t.Fatal(err)
	}
	gen := marks[0].Gen
	if string(gen) != string(sp.files[tree].gen[:]) {
		t.Fatalf("the mark has the generation %x, the file %x", gen, sp.files[tree].gen)
	}

	// A command on another host does not find the file, marks all leaves
	// dirty and removes the mark. The next apply writes it again, and an
	// apply that finds the mark keeps it.
	if err := queries.DeleteSpoolMark(ctx, pool, sp.mtreeSchema, sp.source.slot, tree, gen); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if _, _, err := sendTreeBatchTry(ctx, pool, works, sp); err != nil {
			t.Fatal(err)
		}
		if err := sp.add([]spoolTree{{ref: works[0].ref, oid: oids[0], changes: changes}}); err != nil {
			t.Fatal(err)
		}
		marks := spoolMarks(t, pool, sp)
		if len(marks) != 1 || string(marks[0].Gen) != string(gen) {
			t.Fatalf("marks %+v after apply %d, want the mark of the file", marks, i+1)
		}
	}
	if err := holder.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	if err := sp.replay(ctx, ctx, pool, true); err != nil {
		t.Fatalf("replay: %v", err)
	}
	if marks := spoolMarks(t, pool, sp); len(marks) != 0 {
		t.Fatalf("the replay left the marks %+v", marks)
	}
	if n := dirtyLeaves(t, pool, tree); n != 2 {
		t.Fatalf("the tree has %d dirty leaves, want 2", n)
	}
}

// TestSpoolMarkWithoutFile checks that a mark whose file is not in the spool
// gets all leaves of its tree marked dirty and is removed, and that a damaged
// file with the name of the mark is removed with it.
func TestSpoolMarkWithoutFile(t *testing.T) {
	for _, damaged := range []bool{false, true} {
		name := "lost"
		if damaged {
			name = "damaged"
		}
		t.Run(name, func(t *testing.T) {
			pool, _ := lockWaitTestPool(t)
			ctx := context.Background()
			base := t.TempDir()
			sp, err := openSpool(base, testSource, "ace_cdc_lock_wait_test", 0)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(sp.close)
			tree, oid := markTestTree(t, pool, sp)
			gen := addTestMark(t, pool, sp, tree, oid)
			path := filepath.Join(sp.dir, spoolFileName(tree, gen[:]))
			if damaged {
				if err := os.WriteFile(path, []byte(spoolMagic), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			sp.close()

			sp, err = openSpool(base, testSource, "ace_cdc_lock_wait_test", 0)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(sp.close)
			if err := sp.adoptMarks(spoolMarks(t, pool, sp)); err != nil {
				t.Fatal(err)
			}
			if !sp.pending() {
				t.Fatal("the spool has no work for the mark without a file")
			}
			if err := sp.replay(ctx, ctx, pool, true); err != nil {
				t.Fatalf("replay: %v", err)
			}
			if sp.pending() {
				t.Fatal("the spool still has work after the replay")
			}
			if n := dirtyLeaves(t, pool, tree); n != 2 {
				t.Fatalf("the tree has %d dirty leaves, want 2", n)
			}
			if marks := spoolMarks(t, pool, sp); len(marks) != 0 {
				t.Fatalf("the replay left the marks %+v", marks)
			}
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Fatalf("the damaged file %s is still on disk: %v", path, err)
			}
		})
	}
}

// addTestMark adds to the server a mark of a new generation of tree, as a
// listener in another directory on another host does, and returns the
// generation.
func addTestMark(t *testing.T, pool *pgxpool.Pool, sp *spool, tree string, oid uint32) spoolGen {
	t.Helper()
	gen, err := newSpoolGen()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(context.Background(), queries.AddSpoolMarksSQL(sp.mtreeSchema),
		sp.source.slot, []string{tree}, []uint32{oid}, [][]byte{gen[:]}, "/elsewhere", "other-host"); err != nil {
		t.Fatal(err)
	}
	return gen
}

// TestSpoolOrphanAndNewFile checks that a mark without a file and a new
// file of the same tree keep two marks: the replay of the file removes only
// the mark of its own generation, and the replay of the orphan marks all
// leaves dirty and removes the last mark. The table has no primary key, so
// the replay of the file marks all leaves dirty too; the leaves are set back
// to clean before the replay of the orphan, so the dirty leaves at the end
// come from the orphan only.
func TestSpoolOrphanAndNewFile(t *testing.T) {
	pool, _ := lockWaitTestPool(t)
	ctx := context.Background()
	sp, err := openSpool(t.TempDir(), testSource, "ace_cdc_lock_wait_test", 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sp.close)
	tree, oid := markTestTree(t, pool, sp)
	orphanGen := addTestMark(t, pool, sp, tree, oid)
	if err := sp.adoptMarks(spoolMarks(t, pool, sp)); err != nil {
		t.Fatal(err)
	}

	holder, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Rollback(ctx) }()
	if err := queries.LockTree(ctx, holder, tree); err != nil {
		t.Fatal(err)
	}
	changes := []queries.MtreeKeyChange{{Op: queries.MtreeOpInsert, Key: []string{"1"}}}
	works := []*treeWork{{ref: tableRef{schema: sp.mtreeSchema, table: "t"}, tree: tree, changes: changes}}
	_, oids, err := sendTreeBatchTry(ctx, pool, works, sp)
	if err != nil {
		t.Fatal(err)
	}
	if err := sp.add([]spoolTree{{ref: works[0].ref, oid: oids[0], changes: changes}}); err != nil {
		t.Fatal(err)
	}
	if marks := spoolMarks(t, pool, sp); len(marks) != 2 {
		t.Fatalf("marks %+v, want the mark of the orphan and the mark of the new file", marks)
	}
	if err := holder.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	// The replay of the file removes only the mark of the file.
	orphans := sp.orphans
	sp.orphans = make(map[string]*spoolOrphan)
	if err := sp.replay(ctx, ctx, pool, true); err != nil {
		t.Fatalf("replay of the file: %v", err)
	}
	if marks := spoolMarks(t, pool, sp); len(marks) != 1 || string(marks[0].Gen) != string(orphanGen[:]) {
		t.Fatalf("marks %+v after the replay of the file, want only the mark of the orphan", marks)
	}
	sp.orphans = orphans
	// Set the leaves back to clean, so that only the orphan can dirty them.
	if _, err := pool.Exec(ctx, "UPDATE "+tree+" SET dirty = false WHERE node_level = 0"); err != nil {
		t.Fatalf("reset of the leaves: %v", err)
	}
	if err := sp.replay(ctx, ctx, pool, true); err != nil {
		t.Fatalf("replay of the orphan: %v", err)
	}
	if marks := spoolMarks(t, pool, sp); len(marks) != 0 {
		t.Fatalf("the replay left the marks %+v", marks)
	}
	if n := dirtyLeaves(t, pool, tree); n != 2 {
		t.Fatalf("the tree has %d dirty leaves, want 2", n)
	}
}

// TestSpoolFileWithoutMark checks that a file whose generation has no mark
// is removed when the spool reads the marks from the server: the replay
// that removed its mark applied it.
func TestSpoolFileWithoutMark(t *testing.T) {
	pool, _ := lockWaitTestPool(t)
	base := t.TempDir()
	sp, err := openSpool(base, testSource, "ace_cdc_lock_wait_test", 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sp.close)
	changes := []queries.MtreeKeyChange{{Op: queries.MtreeOpInsert, Key: []string{"1"}}}
	if err := addTrees(t, sp, []spoolTree{{ref: tableRef{schema: "public", table: "t"}, oid: 1, changes: changes}}); err != nil {
		t.Fatal(err)
	}
	path := sp.files[sp.treeOf("public", "t")].path
	sp.close()

	sp, err = openSpool(base, testSource, "ace_cdc_lock_wait_test", 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sp.close)
	if len(sp.files) != 1 {
		t.Fatalf("the open read %d files, want 1", len(sp.files))
	}
	if err := sp.adoptMarks(spoolMarks(t, pool, sp)); err != nil {
		t.Fatal(err)
	}
	if sp.pending() {
		t.Fatal("the spool keeps a file that has no mark")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("the file %s without a mark is still on disk: %v", path, err)
	}
}
