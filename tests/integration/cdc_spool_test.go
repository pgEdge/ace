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

package integration

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/internal/infra/cdc"
	"github.com/pgedge/ace/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// spoolEnv is two tables with trees on the first node, a spool directory
// and a listener that the test starts and stops.
type spoolEnv struct {
	tableA, tableB string
	safeA, safeB   string
	treeA, treeB   string
	dir            string

	stop func()
	wg   sync.WaitGroup
}

// newSpoolEnv creates the tables name_a and name_b on the first node, runs
// mtree init, builds both trees and sets the spool directory to a temporary
// one. The cleanup runs mtree teardown and drops the tables.
func newSpoolEnv(t *testing.T, name string) *spoolEnv {
	t.Helper()
	ctx := context.Background()
	e := &spoolEnv{tableA: name + "_a", tableB: name + "_b", stop: func() {}}
	e.safeA = pgx.Identifier{testSchema, e.tableA}.Sanitize()
	e.safeB = pgx.Identifier{testSchema, e.tableB}.Sanitize()
	e.treeA = pgx.Identifier{config.Cfg.MTree.Schema, fmt.Sprintf("ace_mtree_%s_%s", testSchema, e.tableA)}.Sanitize()
	e.treeB = pgx.Identifier{config.Cfg.MTree.Schema, fmt.Sprintf("ace_mtree_%s_%s", testSchema, e.tableB)}.Sanitize()

	e.dir = t.TempDir()
	oldDir, oldMax := config.Cfg.MTree.CDC.SpoolDir, config.Cfg.MTree.CDC.SpoolMaxMB
	config.Cfg.MTree.CDC.SpoolDir = e.dir
	t.Cleanup(func() {
		config.Cfg.MTree.CDC.SpoolDir, config.Cfg.MTree.CDC.SpoolMaxMB = oldDir, oldMax
	})
	setApplyWindow(t, 100*time.Millisecond)

	// The cleanups run in reverse order: the teardown first, then the
	// drops of the tables. Both are registered before the step that can
	// leave something behind, so a failed setup is cleaned up too.
	t.Cleanup(func() {
		dropCDCTestTable(t, e.tableA)
		dropCDCTestTable(t, e.tableB)
	})
	setupCDCTestTable(t, ctx, e.tableA)
	setupCDCTestTable(t, ctx, e.tableB)
	taskA := newTestMerkleTreeTask(t, testSchema+"."+e.tableA, []string{serviceN1})
	taskB := newTestMerkleTreeTask(t, testSchema+"."+e.tableB, []string{serviceN1})
	require.NoError(t, taskA.RunChecks(false))
	require.NoError(t, taskB.RunChecks(false))
	t.Cleanup(func() {
		if err := taskA.MtreeTeardown(); err != nil {
			t.Errorf("MtreeTeardown failed during cleanup: %v", err)
		}
	})
	require.NoError(t, taskA.MtreeInit())
	require.NoError(t, taskA.BuildMtree())
	require.NoError(t, taskB.BuildMtree())
	return e
}

// startListen starts mtree listen on the first node. The listener stops
// at the end of t at the latest, also when t fails, so that a failed test
// does not leave a listener that holds the slot.
func (e *spoolEnv) startListen(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	e.stop = cancel
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		assert.NoError(t, cdc.ListenForChanges(ctx, pgCluster.ClusterNodes[0]))
	}()
	t.Cleanup(e.stopListen)
	waitForSlotActive(t, context.Background(), pgCluster.Node1Pool, config.Cfg.MTree.CDC.SlotName)
}

// stopListen stops the listener and waits until it ends.
func (e *spoolEnv) stopListen() {
	e.stop()
	e.wg.Wait()
	e.stop = func() {}
}

// exec runs a statement on the first node.
func (e *spoolEnv) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	_, err := pgCluster.Node1Pool.Exec(context.Background(), sql, args...) // nosemgrep
	require.NoError(t, err)
}

// lockTree begins a transaction that holds the lock of tree in exclusive
// mode, as a command that writes the hashes of the tree does.
func (e *spoolEnv) lockTree(t *testing.T, tree string) pgx.Tx {
	t.Helper()
	tx, err := pgCluster.Node1Pool.Begin(context.Background())
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	require.NoError(t, queries.LockTree(context.Background(), tx, tree))
	return tx
}

// spooled reports whether the directory has a spool file of tree. The
// files of a node are in the directories of the slot, of the system
// identifier and of the node, and the name of a file is a hash of the name
// of the tree table, then the generation of the file.
func (e *spoolEnv) spooled(t *testing.T, tree string) bool {
	t.Helper()
	sum := sha256.Sum256([]byte(tree))
	paths, err := filepath.Glob(filepath.Join(e.dir, "*", "*", "*", hex.EncodeToString(sum[:16])+"-*.spool"))
	require.NoError(t, err)
	return len(paths) > 0
}

// spoolFiles returns the number of spool files in the directory.
func (e *spoolEnv) spoolFiles(t *testing.T) int {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(e.dir, "*", "*", "*", "*.spool"))
	require.NoError(t, err)
	return len(paths)
}

// spoolBytes returns the total size in bytes of the spool files in the
// directory.
func (e *spoolEnv) spoolBytes(t *testing.T) int64 {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(e.dir, "*", "*", "*", "*.spool"))
	require.NoError(t, err)
	var total int64
	for _, path := range paths {
		fi, err := os.Stat(path)
		require.NoError(t, err)
		total += fi.Size()
	}
	return total
}

// marks returns the number of spool marks of tree for the slot of CDC.
func (e *spoolEnv) marks(t *testing.T, tree string) int {
	t.Helper()
	var n int
	require.NoError(t, pgCluster.Node1Pool.QueryRow(context.Background(),
		"SELECT count(*) FROM "+pgx.Identifier{config.Cfg.MTree.Schema, "ace_cdc_spool"}.Sanitize()+
			" WHERE slot_name = $1 AND tree_name = $2",
		config.Cfg.MTree.CDC.SlotName, tree).Scan(&n))
	return n
}

// confirmedPast reports whether the slot has confirmed a position after
// lsn. A confirmed position is the end of the commit record of a
// transaction, so a position after lsn belongs to a transaction whose
// commit record ends after lsn.
func confirmedPast(t *testing.T, lsn string) bool {
	t.Helper()
	var past bool
	err := pgCluster.Node1Pool.QueryRow(context.Background(),
		`SELECT confirmed_flush_lsn > $1::pg_lsn FROM pg_replication_slots WHERE slot_name = $2`,
		lsn, config.Cfg.MTree.CDC.SlotName).Scan(&past)
	require.NoError(t, err)
	return past
}

// execLSN runs a statement on the first node in a transaction and returns
// the insert position of the WAL after the statement and before the commit.
// Each transaction that committed before the statement ends at or before
// this position, and the commit record of this transaction ends after it.
// So in a test with no other changes of published tables, a confirmed
// position after it includes the change of the statement.
func execLSN(t *testing.T, sql string) string {
	t.Helper()
	ctx := context.Background()
	tx, err := pgCluster.Node1Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx, sql) // nosemgrep
	require.NoError(t, err)
	var lsn string
	require.NoError(t, tx.QueryRow(ctx, "SELECT pg_current_wal_insert_lsn()::text").Scan(&lsn))
	require.NoError(t, tx.Commit(ctx))
	return lsn
}

// TestListenSpoolsChangesOfLockedTree checks that mtree listen applies the
// changes of a table whose tree is free, keeps in the spool the changes of a
// table whose tree a command holds, confirms the position of both, and
// applies the spool once when the lock is free.
func TestListenSpoolsChangesOfLockedTree(t *testing.T) {
	ctx := context.Background()
	e := newSpoolEnv(t, "customers_spool_locked")
	e.startListen(t)

	writer := e.lockTree(t, e.treeA)
	lsn := execLSN(t, "DELETE FROM "+e.safeA+" WHERE index = 100")
	lsnB := execLSN(t, "DELETE FROM "+e.safeB+" WHERE index = 500")

	require.Eventually(t, func() bool {
		return leafCounterSum(t, ctx, e.treeB, "deletes_since_tree_update") == 1
	}, 30*time.Second, 50*time.Millisecond, "the change of the free tree should be applied")
	require.Eventually(t, func() bool {
		return e.spooled(t, e.treeA)
	}, 10*time.Second, 50*time.Millisecond, "the change of the locked tree should be in the spool")
	assert.Equal(t, int64(0), leafCounterSum(t, ctx, e.treeA, "deletes_since_tree_update"))
	assert.Empty(t, dirtyLeaves(t, ctx, e.treeA))
	require.Eventually(t, func() bool { return confirmedPast(t, lsn) }, 30*time.Second, 100*time.Millisecond,
		"the slot should confirm the spooled change")
	require.Eventually(t, func() bool { return confirmedPast(t, lsnB) }, 30*time.Second, 100*time.Millisecond,
		"the slot should confirm the change of the free tree")

	require.NoError(t, writer.Rollback(ctx))
	require.Eventually(t, func() bool {
		return leafCounterSum(t, ctx, e.treeA, "deletes_since_tree_update") == 1
	}, 10*time.Second, 50*time.Millisecond, "the spool should be applied when the lock is free")
	assert.Equal(t, leavesOfKeys(t, ctx, e.treeA, []int{100}), dirtyLeaves(t, ctx, e.treeA))
	require.Eventually(t, func() bool { return e.spoolFiles(t) == 0 }, 10*time.Second, 50*time.Millisecond,
		"the applied spool file should be removed")
	time.Sleep(2 * time.Second)
	assert.Equal(t, int64(1), leafCounterSum(t, ctx, e.treeA, "deletes_since_tree_update"), "the change should be applied once")
}

// TestListenSpoolAfterFailedApply checks that a failed apply transaction
// leaves nothing in the spool, so that its retry adds the changes once. A
// trigger on the free tree fails the first apply with a deadlock.
func TestListenSpoolAfterFailedApply(t *testing.T) {
	ctx := context.Background()
	e := newSpoolEnv(t, "customers_spool_retry")
	setApplyWindow(t, time.Second)

	seq := pgx.Identifier{testSchema, "cdc_spool_fail_calls"}.Sanitize()
	failFn := pgx.Identifier{testSchema, "cdc_spool_fail_inject"}.Sanitize()
	e.exec(t, fmt.Sprintf(`
		CREATE SEQUENCE %[1]s;
		CREATE FUNCTION %[2]s() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF nextval('%[1]s') <= 1 THEN
				RAISE EXCEPTION 'injected failure' USING ERRCODE = '40P01';
			END IF;
			RETURN NULL;
		END$$;
		CREATE TRIGGER cdc_spool_fail_inject AFTER UPDATE ON %[3]s
			FOR EACH STATEMENT EXECUTE FUNCTION %[2]s();`, seq, failFn, e.treeB))
	t.Cleanup(func() {
		for _, stmt := range []string{"DROP FUNCTION IF EXISTS " + failFn + "() CASCADE", "DROP SEQUENCE IF EXISTS " + seq} {
			if _, err := pgCluster.Node1Pool.Exec(context.Background(), stmt); err != nil { // nosemgrep
				t.Errorf("cleanup %q: %v", stmt, err)
			}
		}
	})
	e.startListen(t)

	writer := e.lockTree(t, e.treeA)
	// Both changes are in one transaction, so they are in one apply item:
	// the failed item has a change of the locked tree and of the free tree.
	require.NoError(t, pgx.BeginFunc(ctx, pgCluster.Node1Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "DELETE FROM "+e.safeA+" WHERE index = 100"); err != nil { // nosemgrep
			return err
		}
		_, err := tx.Exec(ctx, "DELETE FROM "+e.safeB+" WHERE index = 500") // nosemgrep
		return err
	}))
	require.Eventually(t, func() bool {
		return leafCounterSum(t, ctx, e.treeB, "deletes_since_tree_update") == 1
	}, 30*time.Second, 50*time.Millisecond)
	var calls int64
	require.NoError(t, pgCluster.Node1Pool.QueryRow(ctx, "SELECT last_value FROM "+seq).Scan(&calls)) // nosemgrep
	require.Equal(t, int64(2), calls, "the apply should fail once and be tried again")
	// The change of the locked tree goes to the spool after the commit of
	// the free tree, so the file can come a little later than the counter.
	require.Eventually(t, func() bool {
		return e.spooled(t, e.treeA)
	}, 10*time.Second, 50*time.Millisecond, "the change of the locked tree should be in the spool")

	require.NoError(t, writer.Rollback(ctx))
	require.Eventually(t, func() bool { return e.spoolFiles(t) == 0 }, 10*time.Second, 50*time.Millisecond)
	assert.Equal(t, int64(1), leafCounterSum(t, ctx, e.treeA, "deletes_since_tree_update"),
		"the spool should have the change once")
	assert.Zero(t, e.marks(t, e.treeA), "the failed apply should leave no spool mark")
}

// TestSpoolAppliedAtStart checks that a spool that a listener left is
// applied by the next listener before its first change, and by a bounded
// drain; that a drain on a node without the slot stops and keeps the file;
// that a lost file makes the drain mark all leaves of its tree dirty; and
// that a spool file of a tree that is built again is removed.
func TestSpoolAppliedAtStart(t *testing.T) {
	ctx := context.Background()
	e := newSpoolEnv(t, "customers_spool_start")

	// spoolOne leaves one spooled delete of key in the tree of A, with the
	// listener stopped and the lock free.
	spoolOne := func(t *testing.T, key int) {
		t.Helper()
		e.startListen(t)
		writer := e.lockTree(t, e.treeA)
		lsn := execLSN(t, fmt.Sprintf("DELETE FROM %s WHERE index = %d", e.safeA, key)) // nosemgrep
		require.Eventually(t, func() bool { return e.spooled(t, e.treeA) }, 30*time.Second, 50*time.Millisecond)
		require.Eventually(t, func() bool { return confirmedPast(t, lsn) }, 30*time.Second, 100*time.Millisecond)
		e.stopListen()
		require.NoError(t, writer.Rollback(ctx))
	}

	// Each subtest starts from the state that the subtest before it
	// leaves, so the test stops at the first failed subtest.
	run := func(name string, f func(t *testing.T)) {
		if !t.Run(name, f) {
			t.FailNow()
		}
	}

	run("listen", func(t *testing.T) {
		spoolOne(t, 100)
		require.Equal(t, int64(0), leafCounterSum(t, ctx, e.treeA, "deletes_since_tree_update"))
		// The listener applies the spool before it starts the stream, and
		// the start below returns only when the slot is active. A replay
		// while the stream is idle comes only after one second without
		// changes, so the change must already be in the tree and the file
		// must be gone.
		e.startListen(t)
		require.Equal(t, int64(1), leafCounterSum(t, ctx, e.treeA, "deletes_since_tree_update"),
			"the spool should be applied before the stream starts")
		require.Equal(t, 0, e.spoolFiles(t), "the applied spool file should be removed")
		// Wait longer than the idle period: neither the slot nor the spool
		// should apply the change a second time.
		time.Sleep(2 * time.Second)
		assert.Equal(t, int64(1), leafCounterSum(t, ctx, e.treeA, "deletes_since_tree_update"), "the change should be applied once")
		e.stopListen()
	})

	run("drain", func(t *testing.T) {
		before := leafCounterSum(t, ctx, e.treeA, "deletes_since_tree_update")
		spoolOne(t, 200)
		require.NoError(t, cdc.UpdateFromCDC(context.Background(), pgCluster.ClusterNodes[0]))
		assert.Equal(t, before+1, leafCounterSum(t, ctx, e.treeA, "deletes_since_tree_update"))
		assert.Zero(t, e.spoolFiles(t))
	})

	run("slot missing", func(t *testing.T) {
		slot := config.Cfg.MTree.CDC.SlotName
		before := leafCounterSum(t, ctx, e.treeA, "deletes_since_tree_update")
		spoolOne(t, 250)
		_, err := pgCluster.Node1Pool.Exec(ctx, "SELECT pg_drop_replication_slot($1)", slot)
		require.NoError(t, err)
		recreated := false
		t.Cleanup(func() {
			if !recreated {
				_, _ = pgCluster.Node1Pool.Exec(context.Background(),
					"SELECT pg_create_logical_replication_slot($1, 'pgoutput')", slot)
			}
		})

		err = cdc.UpdateFromCDC(context.Background(), pgCluster.ClusterNodes[0])
		require.ErrorContains(t, err, "does not exist")
		assert.Equal(t, 1, e.spoolFiles(t), "the spool file should stay without the slot")
		assert.Equal(t, before, leafCounterSum(t, ctx, e.treeA, "deletes_since_tree_update"),
			"the spool should not be applied without the slot")

		_, err = pgCluster.Node1Pool.Exec(ctx, "SELECT pg_create_logical_replication_slot($1, 'pgoutput')", slot)
		require.NoError(t, err)
		recreated = true
		require.NoError(t, cdc.UpdateFromCDC(context.Background(), pgCluster.ClusterNodes[0]))
		assert.Equal(t, before+1, leafCounterSum(t, ctx, e.treeA, "deletes_since_tree_update"))
		assert.Zero(t, e.spoolFiles(t))
	})

	run("file lost", func(t *testing.T) {
		clean := func() int {
			var n int
			require.NoError(t, pgCluster.Node1Pool.QueryRow(ctx,
				"SELECT count(*) FROM "+e.treeA+" WHERE node_level = 0 AND NOT dirty").Scan(&n))
			return n
		}
		// The earlier subtests left some leaves dirty.
		e.exec(t, "UPDATE "+e.treeA+" SET dirty = false WHERE node_level = 0")
		spoolOne(t, 270)
		require.Equal(t, 1, e.marks(t, e.treeA), "the spooled tree should have a mark")
		require.Positive(t, clean(), "the spooled change should not reach the tree")
		paths, err := filepath.Glob(filepath.Join(e.dir, "*", "*", "*", "*.spool"))
		require.NoError(t, err)
		require.Len(t, paths, 1)
		require.NoError(t, os.Remove(paths[0]))

		require.NoError(t, cdc.UpdateFromCDC(context.Background(), pgCluster.ClusterNodes[0]))
		assert.Zero(t, clean(), "a lost spool file should make all leaves of its tree dirty")
		assert.Zero(t, e.marks(t, e.treeA), "the mark of the lost file should be removed")
	})

	run("tree built again", func(t *testing.T) {
		spoolOne(t, 300)
		// The tree of A is built again, so its tree table has another OID.
		teardown := newTestMerkleTreeTask(t, testSchema+"."+e.tableA, []string{serviceN1})
		teardown.Mode = "teardown-table"
		require.NoError(t, teardown.MtreeTeardownTable())
		build := newTestMerkleTreeTask(t, testSchema+"."+e.tableA, []string{serviceN1})
		require.NoError(t, build.RunChecks(false))
		require.NoError(t, build.BuildMtree())

		require.NoError(t, cdc.UpdateFromCDC(context.Background(), pgCluster.ClusterNodes[0]))
		assert.Equal(t, int64(0), leafCounterSum(t, ctx, e.treeA, "deletes_since_tree_update"), "the stale spool should not be applied")
		assert.Zero(t, e.spoolFiles(t), "the stale spool file should be removed")
		assert.Empty(t, dirtyLeaves(t, ctx, e.treeA), "the stale spool should leave the tree built again clean")
	})
}

// TestListenSpoolLimit checks that mtree listen keeps the changes of a locked
// tree in the spool until the spool is full, then waits for the lock of the
// tree, and applies every change after the lock is free.
func TestListenSpoolLimit(t *testing.T) {
	ctx := context.Background()
	e := newSpoolEnv(t, "customers_spool_limit")
	config.Cfg.MTree.CDC.SpoolMaxMB = 1
	e.startListen(t)

	writer := e.lockTree(t, e.treeA)
	// About 20 bytes a change in the spool: some parts of 10000 changes fill
	// 1 MB, and the next part waits for the lock.
	var cols string
	require.NoError(t, pgCluster.Node1Pool.QueryRow(ctx, `
		SELECT string_agg(quote_ident(column_name), ', ' ORDER BY ordinal_position)
		FROM information_schema.columns
		WHERE table_schema = $1 AND table_name = $2 AND column_name <> 'index'`, testSchema, e.tableA).Scan(&cols))
	var rows int64
	require.NoError(t, pgCluster.Node1Pool.QueryRow(ctx, "SELECT count(*) FROM "+e.safeA).Scan(&rows)) // nosemgrep
	copies := 80000/rows + 1
	e.exec(t, fmt.Sprintf(`INSERT INTO %[1]s (index, %[2]s)
		SELECT index + 1000000 * g, %[2]s FROM %[1]s, generate_series(1, %[3]d) AS g`, e.safeA, cols, copies)) // nosemgrep
	inserted := rows * copies

	waitTreeLockWaiters(t, e.treeA, 1)
	// The listener waits only when the spool is full, so the file of this
	// tree must already hold at least spool_max_mb of changes.
	require.True(t, e.spooled(t, e.treeA), "changes should go to the spool before the wait")
	assert.GreaterOrEqual(t, e.spoolBytes(t), int64(config.Cfg.MTree.CDC.SpoolMaxMB)<<20,
		"the spool should reach the limit before the listener waits")
	assert.Equal(t, int64(0), leafCounterSum(t, ctx, e.treeA, "inserts_since_tree_update"))

	require.NoError(t, writer.Rollback(ctx))
	require.Eventually(t, func() bool {
		return leafCounterSum(t, ctx, e.treeA, "inserts_since_tree_update") == inserted
	}, 60*time.Second, 100*time.Millisecond, "every insert should be counted once")
	require.Eventually(t, func() bool { return e.spoolFiles(t) == 0 }, 10*time.Second, 50*time.Millisecond)
}

// TestMtreeUpdateNextToListen checks that mtree update runs next to mtree
// listen: it does not read the slot, and the changes that come while it
// writes the tree go to the spool and are applied after it. A trigger on
// the tree table makes the update wait for an advisory lock that the test
// holds, so the update holds the tree until the test sees the spool file.
func TestMtreeUpdateNextToListen(t *testing.T) {
	ctx := context.Background()
	e := newSpoolEnv(t, "customers_spool_update")
	const gateKey int64 = 0x4143455f53504f4f

	listen := newTestMerkleTreeTask(t, testSchema+"."+e.tableA, []string{serviceN1})
	listen.Mode = "listen"
	require.NoError(t, listen.Validate())
	require.NoError(t, listen.HoldTables())
	defer listen.ReleaseTables()
	e.startListen(t)

	slowFn := pgx.Identifier{testSchema, "cdc_spool_slow_update"}.Sanitize()
	e.exec(t, fmt.Sprintf(`
		CREATE FUNCTION %[1]s() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF starts_with(current_setting('application_name'), 'ace mtree update') THEN
				PERFORM pg_advisory_xact_lock_shared(%[3]d);
			END IF;
			RETURN NULL;
		END$$;
		CREATE TRIGGER cdc_spool_slow_update AFTER UPDATE ON %[2]s
			FOR EACH STATEMENT EXECUTE FUNCTION %[1]s();`, slowFn, e.treeA, gateKey))
	t.Cleanup(func() {
		if _, err := pgCluster.Node1Pool.Exec(context.Background(), "DROP FUNCTION IF EXISTS "+slowFn+"() CASCADE"); err != nil { // nosemgrep
			t.Errorf("cleanup: %v", err)
		}
	})
	// The gate connection holds the lock that the trigger waits for, and
	// closing it lets the update continue.
	pooled, err := pgCluster.Node1Pool.Acquire(ctx)
	require.NoError(t, err)
	gate := pooled.Hijack()
	t.Cleanup(func() { _ = gate.Close(context.Background()) })
	_, err = gate.Exec(ctx, "SELECT pg_advisory_lock($1)", gateKey)
	require.NoError(t, err)
	// A dirty leaf, so that the update writes the tree.
	e.exec(t, "UPDATE "+e.treeA+" SET dirty = true WHERE node_level = 0 AND node_position = 0")

	update := newTestMerkleTreeTask(t, testSchema+"."+e.tableA, []string{serviceN1})
	update.Mode = "update"
	require.NoError(t, update.RunChecks(false))
	done := startWorker(t, func(ctx context.Context) error {
		update.Ctx = ctx
		return update.UpdateMtree(true)
	})
	waitTreeLockHeldExclusive(t, e.treeA)

	e.exec(t, "DELETE FROM "+e.safeA+" WHERE index = 100")
	require.Eventually(t, func() bool { return e.spooled(t, e.treeA) }, 10*time.Second, 50*time.Millisecond,
		"the change should go to the spool while the update holds the tree")
	require.NoError(t, gate.Close(ctx))

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(60 * time.Second):
		t.Fatal("the update did not end")
	}
	assert.Equal(t, []string{serviceN1}, update.CDCSkippedNodes, "the update should not read the slot that listen holds")
	require.Eventually(t, func() bool {
		return leafCounterSum(t, ctx, e.treeA, "deletes_since_tree_update") == 1
	}, 10*time.Second, 50*time.Millisecond, "the spool should be applied after the update")
	assert.Equal(t, leavesOfKeys(t, ctx, e.treeA, []int{100}), dirtyLeaves(t, ctx, e.treeA))
	require.Eventually(t, func() bool { return e.spoolFiles(t) == 0 }, 10*time.Second, 50*time.Millisecond,
		"the applied spool file should be removed")
}
