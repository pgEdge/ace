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
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/internal/consistency/mtree"
	"github.com/pgedge/ace/internal/infra/cdc"
	"github.com/pgedge/ace/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// treeLockEnv is a table with a built tree on the first node, for the tests
// of the lock of a tree.
type treeLockEnv struct {
	task  *mtree.MerkleTreeTask
	table string
	tree  string
	// leaf is the position of the leaf of key.
	leaf int64
	key  int
}

// newTreeLockEnv creates the table tableName on the first node, runs mtree
// init and builds its tree. The cleanup runs mtree teardown and drops the
// table.
func newTreeLockEnv(t *testing.T, tableName string) *treeLockEnv {
	t.Helper()
	ctx := context.Background()
	// The cleanups run in reverse order: the teardown first, then the
	// drop of the table. Both are registered before the step that can
	// leave something behind, so a failed setup is cleaned up too.
	t.Cleanup(func() {
		dropCDCTestTable(t, tableName)
	})
	setupCDCTestTable(t, ctx, tableName)
	task := newTestMerkleTreeTask(t, testSchema+"."+tableName, []string{serviceN1})
	require.NoError(t, task.RunChecks(false))
	t.Cleanup(func() {
		if err := task.MtreeTeardown(); err != nil {
			t.Errorf("MtreeTeardown failed during cleanup: %v", err)
		}
	})
	require.NoError(t, task.MtreeInit())
	require.NoError(t, task.BuildMtree())

	e := &treeLockEnv{
		task:  task,
		table: pgx.Identifier{testSchema, tableName}.Sanitize(),
		tree:  pgx.Identifier{config.Cfg.MTree.Schema, fmt.Sprintf("ace_mtree_%s_%s", testSchema, tableName)}.Sanitize(),
		key:   10,
	}
	leaves := leavesOfKeys(t, ctx, e.tree, []int{e.key})
	require.Len(t, leaves, 1)
	e.leaf = leaves[0]
	return e
}

// changeKey changes the row of the key of the environment and commits.
func (e *treeLockEnv) changeKey(t *testing.T, suffix string) {
	t.Helper()
	_, err := pgCluster.Node1Pool.Exec(context.Background(), fmt.Sprintf( // nosemgrep
		"UPDATE %s SET email = email || $1 WHERE index = %d", e.table, e.key), suffix)
	require.NoError(t, err)
}

// markLeaf marks the leaf of the key dirty in tx, as an apply of CDC does.
func (e *treeLockEnv) markLeaf(t *testing.T, tx pgx.Tx) {
	t.Helper()
	_, err := tx.Exec(context.Background(), fmt.Sprintf( // nosemgrep
		"UPDATE %s SET dirty = true WHERE node_level = 0 AND node_position = $1", e.tree), e.leaf)
	require.NoError(t, err)
}

// leafState returns whether the leaf of the key is dirty, and its hash.
func (e *treeLockEnv) leafState(t *testing.T) (bool, []byte) {
	t.Helper()
	var dirty bool
	var hash []byte
	err := pgCluster.Node1Pool.QueryRow(context.Background(), fmt.Sprintf( // nosemgrep
		"SELECT dirty, leaf_hash FROM %s WHERE node_level = 0 AND node_position = $1", e.tree), e.leaf).Scan(&dirty, &hash)
	require.NoError(t, err)
	return dirty, hash
}

// update runs mtree update with ctx and without the CDC drain, so that only
// the test changes the dirty marks. The task gets the background context
// back at the end, because the cleanup of the environment uses it.
func (e *treeLockEnv) update(ctx context.Context) error {
	e.task.NoCDC = true
	e.task.Ctx = ctx
	defer func() { e.task.Ctx = context.Background() }()
	return e.task.UpdateMtree(true)
}

// waitTreeLockWaiters waits until n requests for the lock of the tree table
// tree wait in the database of the first node.
func waitTreeLockWaiters(t *testing.T, tree string, n int) {
	t.Helper()
	require.Eventually(t, func() bool {
		var waiting int
		err := pgCluster.Node1Pool.QueryRow(context.Background(),
			`SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND classid = $1::int4::oid
			 AND objid = $2::regclass::oid
			 AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
			 AND NOT granted`,
			queries.TreeLockClass, tree).Scan(&waiting)
		require.NoError(t, err)
		return waiting == n
	}, 10*time.Second, 20*time.Millisecond, "%d requests for a tree lock should wait", n)
}

// waitTreeLockHeldExclusive waits until a session holds the lock of the
// tree table tree in exclusive mode in the database of the first node.
func waitTreeLockHeldExclusive(t *testing.T, tree string) {
	t.Helper()
	require.Eventually(t, func() bool {
		var held int
		err := pgCluster.Node1Pool.QueryRow(context.Background(),
			`SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND classid = $1::int4::oid
			 AND objid = $2::regclass::oid
			 AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
			 AND mode = 'ExclusiveLock' AND granted`,
			queries.TreeLockClass, tree).Scan(&held)
		require.NoError(t, err)
		return held == 1
	}, 10*time.Second, 20*time.Millisecond, "a session should hold a tree lock in exclusive mode")
}

// TestCDCDrainWaitsForTreeLock checks that the apply of a bounded drain
// waits while a command that writes the hashes of the tree holds its lock,
// and applies the change after that command ends.
func TestCDCDrainWaitsForTreeLock(t *testing.T) {
	ctx := context.Background()
	e := newTreeLockEnv(t, "customers_tree_lock_drain")
	e.changeKey(t, ".drain")

	writer, err := pgCluster.Node1Pool.Begin(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Rollback(context.Background()) })
	require.NoError(t, queries.LockTree(ctx, writer, e.tree))

	done := startWorker(t, func(ctx context.Context) error {
		return cdc.UpdateFromCDC(ctx, pgCluster.ClusterNodes[0])
	})
	// A cancel does not stop the wait of the drain for the tree lock. So
	// when the test stops early, the writer must release the lock before
	// the cleanup of the worker waits for the drain to end.
	t.Cleanup(func() { _ = writer.Rollback(context.Background()) })
	waitTreeLockWaiters(t, e.tree, 1)
	dirty, _ := e.leafState(t)
	assert.False(t, dirty, "the drain should not mark the leaf while the tree is locked")

	require.NoError(t, writer.Rollback(ctx))
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		t.Fatal("the drain did not end after the tree lock was free")
	}
	dirty, _ = e.leafState(t)
	assert.True(t, dirty, "the drain should mark the leaf after the tree lock is free")
}

// TestMtreeUpdateHashesAfterCDCApply checks the order "apply first" with
// the default isolation level.
func TestMtreeUpdateHashesAfterCDCApply(t *testing.T) {
	e := newTreeLockEnv(t, "customers_tree_lock_apply_first")
	checkUpdateHashesAfterCDCApply(t, e)
}

// TestMtreeUpdateHashesAfterCDCApplyRepeatableRead checks the order "apply
// first" when the default isolation level of the role is REPEATABLE READ.
// The update must still see the mark that the apply committed while the
// update waited for the lock of the tree.
func TestMtreeUpdateHashesAfterCDCApplyRepeatableRead(t *testing.T) {
	ctx := context.Background()
	e := newTreeLockEnv(t, "customers_tree_lock_apply_first_rr")

	// The role default applies only to new sessions. The cleanup closes
	// the sessions of the test pool, so that no later test gets one that
	// started with this default.
	t.Cleanup(func() {
		_, err := pgCluster.Node1Pool.Exec(context.Background(), "ALTER ROLE CURRENT_USER RESET default_transaction_isolation")
		require.NoError(t, err)
		pgCluster.Node1Pool.Reset()
	})
	_, err := pgCluster.Node1Pool.Exec(ctx, "ALTER ROLE CURRENT_USER SET default_transaction_isolation = 'repeatable read'")
	require.NoError(t, err)

	checkUpdateHashesAfterCDCApply(t, e)
}

// checkUpdateHashesAfterCDCApply runs the order "apply first" on the tree
// of e: an apply of CDC holds the tree, a change of the row commits, and
// the apply marks the leaf. The update waits for the apply, so the hash
// that it stores covers the change.
func checkUpdateHashesAfterCDCApply(t *testing.T, e *treeLockEnv) {
	t.Helper()
	ctx := context.Background()
	_, original := e.leafState(t)

	apply, err := pgCluster.Node1Pool.Begin(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = apply.Rollback(context.Background()) })
	require.NoError(t, queries.LockTreesShared(ctx, apply, []string{e.tree}))

	done := startWorker(t, e.update)
	waitTreeLockWaiters(t, e.tree, 1)

	e.changeKey(t, ".first")
	e.markLeaf(t, apply)
	require.NoError(t, apply.Commit(ctx))
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(60 * time.Second):
		t.Fatal("the update did not end after the apply")
	}
	dirty, stored := e.leafState(t)
	require.False(t, dirty, "the update should store the hash of the leaf")
	require.NotEqual(t, original, stored, "the update should replace the hash that the build stored")

	// The hash of the leaf computed again from the table is the same.
	_, err = pgCluster.Node1Pool.Exec(ctx, fmt.Sprintf( // nosemgrep
		"UPDATE %s SET dirty = true WHERE node_level = 0 AND node_position = $1", e.tree), e.leaf)
	require.NoError(t, err)
	require.NoError(t, e.update(ctx))
	_, fresh := e.leafState(t)
	assert.Equal(t, fresh, stored, "the stored hash should cover the change that the apply marked")
}

// TestCDCApplyMarksAfterMtreeUpdate checks the order "update first": the
// update holds the tree and computes the hash of a dirty leaf, and an apply
// of CDC marks the same leaf. The apply waits until the update commits, so
// the leaf stays dirty. The test makes the update wait in the middle with a
// lock of the table, which the hash of the leaf waits for.
func TestCDCApplyMarksAfterMtreeUpdate(t *testing.T) {
	ctx := context.Background()
	e := newTreeLockEnv(t, "customers_tree_lock_update_first")
	e.changeKey(t, ".before")
	_, err := pgCluster.Node1Pool.Exec(ctx, fmt.Sprintf( // nosemgrep
		"UPDATE %s SET dirty = true WHERE node_level = 0 AND node_position = $1", e.tree), e.leaf)
	require.NoError(t, err)

	pause, err := pgCluster.Node1Pool.Begin(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = pause.Rollback(context.Background()) })
	_, err = pause.Exec(ctx, "LOCK TABLE "+e.table+" IN ACCESS EXCLUSIVE MODE") // nosemgrep
	require.NoError(t, err)

	updated := startWorker(t, e.update)
	waitTreeLockHeldExclusive(t, e.tree)

	applied := startWorker(t, func(ctx context.Context) error {
		apply, err := pgCluster.Node1Pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer apply.Rollback(context.Background())
		if err := queries.LockTreesShared(ctx, apply, []string{e.tree}); err != nil {
			return err
		}
		if _, err := apply.Exec(ctx, fmt.Sprintf( // nosemgrep
			"UPDATE %s SET dirty = true WHERE node_level = 0 AND node_position = $1", e.tree), e.leaf); err != nil {
			return err
		}
		return apply.Commit(ctx)
	})
	waitTreeLockWaiters(t, e.tree, 1)

	require.NoError(t, pause.Rollback(ctx))
	for name, ch := range map[string]<-chan error{"update": updated, "apply": applied} {
		select {
		case err := <-ch:
			require.NoError(t, err, name)
		case <-time.After(60 * time.Second):
			t.Fatalf("the %s did not end", name)
		}
	}
	dirty, _ := e.leafState(t)
	assert.True(t, dirty, "the mark of the apply should stay after the update")
}
