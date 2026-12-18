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
	"github.com/jackc/pgx/v5/pgxpool"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/config"
	"github.com/stretchr/testify/require"
)

// filterRows returns the values of the index column of the rows of q on the
// pool that pass filter.
func filterRows(t *testing.T, pool *pgxpool.Pool, q, filter string) []int {
	t.Helper()
	rows, err := pool.Query(context.Background(), "SELECT index FROM "+q+" WHERE "+filter+" ORDER BY index")
	require.NoError(t, err)
	ids, err := pgx.CollectRows(rows, pgx.RowTo[int])
	require.NoError(t, err)
	return ids
}

func testBlockmapNarrow(t *testing.T, composite bool) {
	ctx := context.Background()
	table := "bm_customers"
	if composite {
		table = "bm_customers_ck"
	}
	q := setupBlockmapTable(t, table, composite)
	require.NoError(t, newTestBlockmapTableTask(q).Build())

	filter, err := newTestBlockmapTableTask(q).Narrow()
	require.NoError(t, err)
	require.Equal(t, "FALSE", filter, "equal tables must have equal blocks")
	limited := newTestBlockmapTableTask(q)
	limited.MaxConnections = 1
	_, err = limited.Narrow()
	require.ErrorContains(t, err, "is below the 2 that the block lists need", "one connection per node is too few for the block lists")
	var oid uint32
	require.NoError(t, pgCluster.Node2Pool.QueryRow(ctx, "SELECT $1::regclass::oid", q).Scan(&oid))
	end := showOtherClaim(t, fmt.Sprintf("ace bmap build w%d 0123456789ab", oid))
	_, err = newTestBlockmapTableTask(q).Narrow()
	end()
	require.ErrorIs(t, err, utils.ErrTableBusy, "table-diff stops while build works with its table")

	// A change on node 2 only, without listen: the diff reads the slot.
	_, err = pgCluster.Node2Pool.Exec(ctx, "UPDATE "+q+" SET city = 'changed' WHERE index = 4321")
	require.NoError(t, err)
	fresh := newTestBlockmapTableTask(q)
	filter, err = fresh.Narrow()
	require.NoError(t, err)
	require.Empty(t, fresh.SlotSkippedNodes, "the diff read the slot on every node")
	require.NotEqual(t, "FALSE", filter)
	ids := filterRows(t, pgCluster.Node2Pool, q, filter)
	require.Contains(t, ids, 4321)
	require.Less(t, len(ids), 10000, "the filter must keep only the changed blocks")

	// Another change while listen runs: the diff does not wait for listen,
	// so it finds the change once listen has marked it.
	listenTask := newTestBlockmapTask([]string{serviceN1, serviceN2})
	listenCtx, stop := context.WithCancel(context.Background())
	listenTask.Ctx = listenCtx
	listenDone := make(chan error, 1)
	go func() { listenDone <- listenTask.Listen(listenCtx) }()
	t.Cleanup(func() {
		stop()
		if err := <-listenDone; err != nil {
			t.Errorf("blockmap listen failed: %v", err)
		}
	})
	// requireListenRuns fails the test if listen has stopped. It keeps the
	// error of listen for the cleanup.
	requireListenRuns := func() {
		select {
		case err := <-listenDone:
			listenDone <- err
			require.Failf(t, "blockmap listen stopped", "%v", err)
		default:
		}
	}
	require.Eventually(t, func() bool {
		for _, pool := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
			var active bool
			_ = pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1 AND active)",
				config.Get().BlockMap.Slot()).Scan(&active)
			if !active {
				return false
			}
		}
		return true
	}, 20*time.Second, 100*time.Millisecond, "blockmap listen did not start on both nodes")

	_, err = pgCluster.Node1Pool.Exec(ctx, "DELETE FROM "+q+" WHERE index = 77")
	require.NoError(t, err)
	var walPos string
	require.NoError(t, pgCluster.Node1Pool.QueryRow(ctx, "SELECT pg_current_wal_lsn()::text").Scan(&walPos))
	require.Eventually(t, func() bool {
		var passed bool
		_ = pgCluster.Node1Pool.QueryRow(ctx,
			"SELECT confirmed_flush_lsn >= $2::pg_lsn FROM pg_replication_slots WHERE slot_name = $1",
			config.Get().BlockMap.Slot(), walPos).Scan(&passed)
		return passed
	}, 30*time.Second, 100*time.Millisecond, "listen did not mark the change")
	requireListenRuns()
	underListen := newTestBlockmapTableTask(q)
	filter, err = underListen.Narrow()
	require.NoError(t, err)
	require.Len(t, underListen.SlotSkippedNodes, 2, "listen reads the slot, so the result is incomplete")
	require.NotEqual(t, "FALSE", filter)
	ids1 := filterRows(t, pgCluster.Node1Pool, q, filter)
	ids2 := filterRows(t, pgCluster.Node2Pool, q, filter)
	require.Contains(t, ids2, 77, "the block of the deleted row must differ")
	require.NotContains(t, ids1, 77)
	require.Contains(t, ids2, 4321, "the earlier change must still differ")
	requireListenRuns()
}

func TestBlockmapNarrow(t *testing.T) {
	testBlockmapNarrow(t, false)
}

func TestBlockmapNarrowCompositeKey(t *testing.T) {
	testBlockmapNarrow(t, true)
}

// innerBlocksSQL returns the query of the start and the end of the blocks
// of q, a table with a one-column key, that have both, in key order. The
// end of a block is the start of the next block.
func innerBlocksSQL(t *testing.T, q string) string {
	return "SELECT s_1, e_1 FROM (SELECT s_1, lead(s_1) OVER (ORDER BY s_1 NULLS FIRST) AS e_1 FROM " +
		blockTableOf(t, q) + ") b WHERE s_1 IS NOT NULL AND e_1 IS NOT NULL ORDER BY s_1"
}

// TestBlockmapNarrowBlockWithoutRows removes all rows of one block on node
// 1 and of another block on node 2, and analyzes the table on node 2 only,
// so that node 1 has the higher estimate of rows and table-diff cuts the
// blocks there. The filter of the differing blocks has no rows of the
// first block on node 1; table-diff must still report every removed row.
func TestBlockmapNarrowBlockWithoutRows(t *testing.T) {
	ctx := context.Background()
	q := setupBlockmapTable(t, "bm_no_rows", false)
	require.NoError(t, newTestBlockmapTableTask(q).Build())

	removed := 0
	for i, pool := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
		var start, end int
		require.NoError(t, pool.QueryRow(ctx, innerBlocksSQL(t, q)+" OFFSET $1 LIMIT 1", i*5).Scan(&start, &end))
		tag, err := pool.Exec(ctx, "DELETE FROM "+q+" WHERE index >= $1 AND index < $2", start, end)
		require.NoError(t, err)
		require.Positive(t, tag.RowsAffected())
		removed += int(tag.RowsAffected())
	}
	_, err := pgCluster.Node2Pool.Exec(ctx, "ANALYZE "+q)
	require.NoError(t, err)

	filter, err := newTestBlockmapTableTask(q).Narrow()
	require.NoError(t, err)
	require.NotEqual(t, "FALSE", filter)
	env := newSpockEnv()
	task := env.newTableDiffTask(t, q, []string{serviceN1, serviceN2})
	task.TableFilter = filter
	task.FilterMayBeEmpty = true
	require.NoError(t, task.RunChecks(false))
	require.NoError(t, task.ExecuteTask())
	report := readDiffReport(t, task.DiffFilePath)
	require.Equal(t, removed, report.Summary.DiffRowsCount[env.pairKey()], "every removed row must be reported")
}

// TestBlockmapNarrowAnchorWithoutRows removes all rows of one block on node
// 1, and all rows but one of the same block on node 2. Node 1 keeps its old
// statistics, so its estimate is the higher one and table-diff checks the
// filter there, where no row passes it. table-diff must refuse such a
// filter from a user, and accept it from blockmap and report the row.
func TestBlockmapNarrowAnchorWithoutRows(t *testing.T) {
	ctx := context.Background()
	q := setupBlockmapTable(t, "bm_anchor_no_rows", false)
	_, err := pgCluster.Node1Pool.Exec(ctx, "ALTER TABLE "+q+" SET (autovacuum_enabled = false)")
	require.NoError(t, err)
	_, err = pgCluster.Node1Pool.Exec(ctx, "ANALYZE "+q)
	require.NoError(t, err)
	require.NoError(t, newTestBlockmapTableTask(q).Build())

	var start, end int
	require.NoError(t, pgCluster.Node1Pool.QueryRow(ctx, innerBlocksSQL(t, q)+" OFFSET 3 LIMIT 1").Scan(&start, &end))
	_, err = pgCluster.Node1Pool.Exec(ctx, "DELETE FROM "+q+" WHERE index >= $1 AND index < $2", start, end)
	require.NoError(t, err)
	_, err = pgCluster.Node2Pool.Exec(ctx, "DELETE FROM "+q+" WHERE index > $1 AND index < $2", start, end)
	require.NoError(t, err)
	_, err = pgCluster.Node2Pool.Exec(ctx, "ANALYZE "+q)
	require.NoError(t, err)

	filter, err := newTestBlockmapTableTask(q).Narrow()
	require.NoError(t, err)
	require.NotEqual(t, "FALSE", filter)
	require.Empty(t, filterRows(t, pgCluster.Node1Pool, q, filter), "no row of node 1 may pass the filter")

	env := newSpockEnv()
	strict := env.newTableDiffTask(t, q, []string{serviceN1, serviceN2})
	strict.TableFilter = filter
	err = strict.RunChecks(false)
	if err == nil {
		err = strict.ExecuteTask()
	}
	require.ErrorContains(t, err, "table filter produced no rows", "a filter of the user with no rows must still be refused")

	task := env.newTableDiffTask(t, q, []string{serviceN1, serviceN2})
	task.TableFilter = filter
	task.FilterMayBeEmpty = true
	require.NoError(t, task.RunChecks(false))
	require.NoError(t, task.ExecuteTask())
	report := readDiffReport(t, task.DiffFilePath)
	require.Equal(t, 1, report.Summary.DiffRowsCount[env.pairKey()], "the row that only node 2 has must be reported")
}

// TestBlockmapDiffMarksDifferingBlocks gives the first block on node 2 a
// wrong hash, as a hash made with wrong bounds would be. table-diff must
// compare the rows of the block and mark it dirty on both nodes, so the
// next table-diff hashes it again and finds no difference.
func TestBlockmapDiffMarksDifferingBlocks(t *testing.T) {
	q := setupBlockmapTable(t, "bm_diff_marks", false)
	require.NoError(t, newTestBlockmapTableTask(q).Build())
	execOn(t, pgCluster.Node2Pool, "UPDATE "+blockTableOf(t, q)+" SET hash = '\\x00' WHERE s_1 IS NULL")
	filter, err := newTestBlockmapTableTask(q).Narrow()
	require.NoError(t, err)
	require.NotEqual(t, "FALSE", filter, "a block with another hash must be compared")
	differ, dirty := blockDiffers(t, q)
	require.Equal(t, []string{`{"s_1": null}`}, differ)
	require.Equal(t, []int64{1, 1}, dirty, "table-diff must mark the block dirty on both nodes")
	filter, err = newTestBlockmapTableTask(q).Narrow()
	require.NoError(t, err)
	require.Equal(t, "FALSE", filter, "the block must be hashed again from its rows")
}
