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
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/pgedge/ace/internal/infra/cdc"
	"github.com/pgedge/ace/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestCDCBatchesSmallTransactions checks that CDC applies many small
// transactions in several tables with few tree transactions, and that the
// result is the same as applying them one by one: the leaves of the changed
// keys, and only they, are dirty, and the counters count every delete.
func TestCDCBatchesSmallTransactions(t *testing.T) {
	t.Run("drain", func(t *testing.T) { testCDCBatches(t, false) })
	t.Run("listen", func(t *testing.T) { testCDCBatches(t, true) })
}

func testCDCBatches(t *testing.T, listen bool) {
	ctx := context.Background()
	pool := pgCluster.Node1Pool
	tableA, tableB := "customers_cdc_batch_a", "customers_cdc_batch_b"

	// A long window, so a slow test host does not make the batches small.
	// The drain passes its batch at the target anyway.
	if listen {
		setApplyWindow(t, time.Second)
	} else {
		setApplyWindow(t, time.Minute)
	}

	setupCDCTestTable(t, ctx, tableA)
	setupCDCTestTable(t, ctx, tableB)
	taskA := newTestMerkleTreeTask(t, testSchema+"."+tableA, []string{serviceN1})
	taskB := newTestMerkleTreeTask(t, testSchema+"."+tableB, []string{serviceN1})
	require.NoError(t, taskA.RunChecks(false))
	require.NoError(t, taskB.RunChecks(false))
	// MtreeInit creates the shared publication and slot, so it runs once.
	require.NoError(t, taskA.MtreeInit())
	require.NoError(t, taskA.BuildMtree())
	require.NoError(t, taskB.BuildMtree())

	// A trigger on both tree tables notes the transaction of each statement
	// that updates them, so the test can count the tree transactions.
	xacts := pgx.Identifier{testSchema, "cdc_batch_tree_xacts"}.Sanitize()
	noteXact := pgx.Identifier{testSchema, "cdc_batch_note_xact"}.Sanitize()
	treeA := pgx.Identifier{config.Cfg.MTree.Schema, fmt.Sprintf("ace_mtree_%s_%s", testSchema, tableA)}.Sanitize()
	treeB := pgx.Identifier{config.Cfg.MTree.Schema, fmt.Sprintf("ace_mtree_%s_%s", testSchema, tableB)}.Sanitize()
	_, err := pool.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %[1]s (xid xid8);
		CREATE FUNCTION %[2]s() RETURNS trigger LANGUAGE plpgsql AS
			$$BEGIN INSERT INTO %[1]s VALUES (pg_current_xact_id()); RETURN NULL; END$$;
		CREATE TRIGGER cdc_batch_note_xact AFTER UPDATE ON %[3]s
			FOR EACH STATEMENT EXECUTE FUNCTION %[2]s();
		CREATE TRIGGER cdc_batch_note_xact AFTER UPDATE ON %[4]s
			FOR EACH STATEMENT EXECUTE FUNCTION %[2]s();`,
		xacts, noteXact, treeA, treeB)) // nosemgrep
	require.NoError(t, err)

	var wg sync.WaitGroup
	stopListen := func() {}
	t.Cleanup(func() {
		stopListen()
		wg.Wait()
		if err := taskA.MtreeTeardown(); err != nil {
			t.Errorf("MtreeTeardown failed during cleanup: %v", err)
		}
		for _, stmt := range []string{"DROP TABLE IF EXISTS " + xacts, "DROP FUNCTION IF EXISTS " + noteXact + "()"} {
			if _, err := pool.Exec(context.Background(), stmt); err != nil { // nosemgrep
				t.Errorf("cleanup %q: %v", stmt, err)
			}
		}
		dropCDCTestTable(t, tableA)
		dropCDCTestTable(t, tableB)
	})

	require.Empty(t, dirtyLeaves(t, ctx, treeA), "a new tree has no dirty leaves")
	require.Empty(t, dirtyLeaves(t, ctx, treeB), "a new tree has no dirty leaves")

	if listen {
		listenCtx, cancel := context.WithCancel(context.Background())
		stopListen = cancel
		wg.Add(1)
		go func() {
			defer wg.Done()
			assert.NoError(t, cdc.ListenForChanges(listenCtx, pgCluster.ClusterNodes[0]))
		}()
		waitForSlotActive(t, ctx, pool, config.Cfg.MTree.CDC.SlotName)
	}

	// Each statement is one transaction: an update of a key of A, an update
	// of one hot row of A, and a delete of the same key of B. The delete is
	// the last change, so when the counters of B count all deletes, every
	// change is applied.
	const rounds = 30
	safeA := pgx.Identifier{testSchema, tableA}.Sanitize()
	safeB := pgx.Identifier{testSchema, tableB}.Sanitize()
	var keys []int
	for i := 0; i < rounds; i++ {
		k := 10 + i*30
		keys = append(keys, k)
		for _, stmt := range []string{
			fmt.Sprintf("UPDATE %s SET email = email || '.batch' WHERE index = %d", safeA, k),
			fmt.Sprintf("UPDATE %s SET email = email || '.hot' WHERE index = 1", safeA),
			fmt.Sprintf("DELETE FROM %s WHERE index = %d", safeB, k),
		} {
			_, err := pool.Exec(ctx, stmt) // nosemgrep
			require.NoError(t, err)
		}
	}
	const txns = 3 * rounds

	if listen {
		require.Eventually(t, func() bool {
			return leafCounterSum(t, ctx, treeB, "deletes_since_tree_update") == rounds
		}, 30*time.Second, 50*time.Millisecond, "listen should apply every change")
	} else {
		require.NoError(t, cdc.UpdateFromCDC(context.Background(), pgCluster.ClusterNodes[0]))
	}

	assert.Equal(t, leavesOfKeys(t, ctx, treeA, append([]int{1}, keys...)), dirtyLeaves(t, ctx, treeA))
	assert.Equal(t, leavesOfKeys(t, ctx, treeB, keys), dirtyLeaves(t, ctx, treeB))
	assert.Equal(t, int64(rounds), leafCounterSum(t, ctx, treeB, "deletes_since_tree_update"))
	assert.Equal(t, int64(0), leafCounterSum(t, ctx, treeB, "inserts_since_tree_update"))
	assert.Equal(t, int64(0), leafCounterSum(t, ctx, treeA, "inserts_since_tree_update")+leafCounterSum(t, ctx, treeA, "deletes_since_tree_update"))

	// One by one, the transactions would take one tree transaction each.
	var treeXacts int
	require.NoError(t, pool.QueryRow(ctx, "SELECT count(DISTINCT xid::text) FROM "+xacts).Scan(&treeXacts)) // nosemgrep
	t.Logf("%d source transactions applied in %d tree transactions", txns, treeXacts)
	require.Greater(t, treeXacts, 0)
	if listen {
		assert.LessOrEqual(t, treeXacts, txns/3, "listen should join the transactions into batches")
	} else {
		assert.LessOrEqual(t, treeXacts, 5, "the drain should join the transactions into batches")
	}
}

// setApplyWindow sets the apply window of CDC for the time of the test.
func setApplyWindow(t *testing.T, window time.Duration) {
	t.Helper()
	old := config.Cfg.MTree.CDC.CDCApplyBatchMs
	config.Cfg.MTree.CDC.CDCApplyBatchMs = int(window / time.Millisecond)
	t.Cleanup(func() { config.Cfg.MTree.CDC.CDCApplyBatchMs = old })
}

// dirtyLeaves returns the positions of the dirty leaves of the tree table.
func dirtyLeaves(t *testing.T, ctx context.Context, tree string) []int64 {
	t.Helper()
	var leaves []int64
	err := pgCluster.Node1Pool.QueryRow(ctx, fmt.Sprintf( // nosemgrep
		`SELECT coalesce(array_agg(node_position ORDER BY node_position), '{}')
		 FROM %s WHERE node_level = 0 AND dirty`, tree)).Scan(&leaves)
	require.NoError(t, err)
	return leaves
}

// leavesOfKeys returns the positions of the leaves that hold the integer
// keys, in the order of the positions, each once.
func leavesOfKeys(t *testing.T, ctx context.Context, tree string, keys []int) []int64 {
	t.Helper()
	var leaves []int64
	err := pgCluster.Node1Pool.QueryRow(ctx, fmt.Sprintf(`
		SELECT coalesce(array_agg(DISTINCT p ORDER BY p), '{}')
		FROM (
			SELECT coalesce((
				SELECT mt.node_position FROM %s mt
				WHERE mt.node_level = 0 AND mt.range_start <= k
					AND (mt.range_end IS NULL OR mt.range_end > mt.range_start)
				ORDER BY mt.range_start DESC, mt.node_position DESC
				LIMIT 1), 0) AS p
			FROM unnest($1::int[]) AS k
		) s`, tree), keys).Scan(&leaves) // nosemgrep
	require.NoError(t, err)
	return leaves
}

// leafCounterSum returns the sum of a counter column over the leaves.
func leafCounterSum(t *testing.T, ctx context.Context, tree, column string) int64 {
	t.Helper()
	var sum int64
	err := pgCluster.Node1Pool.QueryRow(ctx, fmt.Sprintf( // nosemgrep
		"SELECT coalesce(sum(%s), 0) FROM %s WHERE node_level = 0", pgx.Identifier{column}.Sanitize(), tree)).Scan(&sum)
	require.NoError(t, err)
	return sum
}

// TestCDCBatchFailureIsAtomic checks that a tree transaction of CDC is
// applied completely or not at all. A trigger on the second tree table
// fails its statement after the statement on the first tree table has run
// in the same tree transaction. A permanent failure stops the drain and
// leaves both trees as before, and the next drain applies every change
// once. A deadlock is tried again, and the changes are applied once.
func TestCDCBatchFailureIsAtomic(t *testing.T) {
	t.Run("permanent", func(t *testing.T) { testCDCBatchFailure(t, "P0001", 1_000_000) })
	t.Run("deadlock", func(t *testing.T) { testCDCBatchFailure(t, "40P01", 1) })
}

func testCDCBatchFailure(t *testing.T, errCode string, failures int) {
	ctx := context.Background()
	pool := pgCluster.Node1Pool
	tableA, tableB := "customers_cdc_fail_a", "customers_cdc_fail_b"

	// A long window puts both transactions in one batch: the drain passes
	// its batch at the target.
	setApplyWindow(t, time.Minute)

	setupCDCTestTable(t, ctx, tableA)
	setupCDCTestTable(t, ctx, tableB)
	taskA := newTestMerkleTreeTask(t, testSchema+"."+tableA, []string{serviceN1})
	taskB := newTestMerkleTreeTask(t, testSchema+"."+tableB, []string{serviceN1})
	require.NoError(t, taskA.RunChecks(false))
	require.NoError(t, taskB.RunChecks(false))
	require.NoError(t, taskA.MtreeInit())
	require.NoError(t, taskA.BuildMtree())
	require.NoError(t, taskB.BuildMtree())

	seq := pgx.Identifier{testSchema, "cdc_fail_calls"}.Sanitize()
	failFn := pgx.Identifier{testSchema, "cdc_fail_inject"}.Sanitize()
	treeA := pgx.Identifier{config.Cfg.MTree.Schema, fmt.Sprintf("ace_mtree_%s_%s", testSchema, tableA)}.Sanitize()
	treeB := pgx.Identifier{config.Cfg.MTree.Schema, fmt.Sprintf("ace_mtree_%s_%s", testSchema, tableB)}.Sanitize()
	// nextval is not rolled back with the failed transaction, so the
	// sequence counts every statement on the tree table of B.
	_, err := pool.Exec(ctx, fmt.Sprintf(`
		CREATE SEQUENCE %[1]s;
		CREATE FUNCTION %[2]s() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF nextval('%[1]s') <= %[3]d THEN
				RAISE EXCEPTION 'injected failure' USING ERRCODE = '%[4]s';
			END IF;
			RETURN NULL;
		END$$;
		CREATE TRIGGER cdc_fail_inject AFTER UPDATE ON %[5]s
			FOR EACH STATEMENT EXECUTE FUNCTION %[2]s();`,
		seq, failFn, failures, errCode, treeB)) // nosemgrep
	require.NoError(t, err)

	t.Cleanup(func() {
		if err := taskA.MtreeTeardown(); err != nil {
			t.Errorf("MtreeTeardown failed during cleanup: %v", err)
		}
		for _, stmt := range []string{"DROP FUNCTION IF EXISTS " + failFn + "() CASCADE", "DROP SEQUENCE IF EXISTS " + seq} {
			if _, err := pool.Exec(context.Background(), stmt); err != nil { // nosemgrep
				t.Errorf("cleanup %q: %v", stmt, err)
			}
		}
		dropCDCTestTable(t, tableA)
		dropCDCTestTable(t, tableB)
	})

	// Two transactions, one per table. The change of A comes first, so the
	// statement on the tree of A runs before the one that fails.
	const keyA, keyB = 100, 500
	_, err = pool.Exec(ctx, fmt.Sprintf("UPDATE %s SET email = email || '.fail' WHERE index = %d", pgx.Identifier{testSchema, tableA}.Sanitize(), keyA)) // nosemgrep
	require.NoError(t, err)
	_, err = pool.Exec(ctx, fmt.Sprintf("DELETE FROM %s WHERE index = %d", pgx.Identifier{testSchema, tableB}.Sanitize(), keyB)) // nosemgrep
	require.NoError(t, err)

	nodeInfo := pgCluster.ClusterNodes[0]
	if failures > 1 {
		err = cdc.UpdateFromCDC(context.Background(), nodeInfo)
		require.Error(t, err)
		require.Contains(t, err.Error(), "injected failure")
		assert.Empty(t, dirtyLeaves(t, ctx, treeA), "the failed tree transaction must leave the tree of A as before")
		assert.Empty(t, dirtyLeaves(t, ctx, treeB))
		assert.Equal(t, int64(0), leafCounterSum(t, ctx, treeB, "deletes_since_tree_update"))

		_, err = pool.Exec(ctx, "DROP TRIGGER cdc_fail_inject ON "+treeB) // nosemgrep
		require.NoError(t, err)
	}
	require.NoError(t, cdc.UpdateFromCDC(context.Background(), nodeInfo))

	assert.Equal(t, leavesOfKeys(t, ctx, treeA, []int{keyA}), dirtyLeaves(t, ctx, treeA))
	assert.Equal(t, leavesOfKeys(t, ctx, treeB, []int{keyB}), dirtyLeaves(t, ctx, treeB))
	assert.Equal(t, int64(1), leafCounterSum(t, ctx, treeB, "deletes_since_tree_update"), "the delete must be counted once")

	var calls int64
	require.NoError(t, pool.QueryRow(ctx, "SELECT last_value FROM "+seq).Scan(&calls)) // nosemgrep
	if failures == 1 {
		assert.Equal(t, int64(2), calls, "the deadlock must be tried again once")
	}
}
