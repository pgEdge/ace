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
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/internal/consistency/blockmap"
	"github.com/pgedge/ace/pkg/config"
	"github.com/stretchr/testify/require"
)

// growLastBlock adds on both nodes copies of the first rows rows of q with
// keys above every key of q, so that the last block of the block list
// grows.
func growLastBlock(t *testing.T, q string, rows int) {
	for _, pool := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
		execOn(t, pool, fmt.Sprintf("INSERT INTO %s SELECT (jsonb_populate_record(NULL::%s, "+
			"to_jsonb(c) || jsonb_build_object('index', c.index + 100000))).* FROM %s c WHERE c.index <= %d", q, q, q, rows))
	}
}

// listState is the block list of a table on one node: its starts in key
// order, its generation and the generation that a split started from.
type listState struct {
	starts []string
	gen    time.Time
	prev   *time.Time
}

// readListState returns the block list of q on the node of pool. One
// statement reads the generations and the starts, so they come from one
// snapshot.
func readListState(t *testing.T, pool *pgxpool.Pool, q string) listState {
	t.Helper()
	schema, table, _ := strings.Cut(q, ".")
	var s listState
	require.NoError(t, pool.QueryRow(context.Background(), "SELECT m.generation, m.prev_generation, "+
		"(SELECT array_agg(coalesce(b.s_1::text, 'open') ORDER BY b.s_1 NULLS FIRST) FROM "+blockTableOf(t, q)+" b) "+
		"FROM "+config.Get().BlockMap.SchemaName()+".ace_blockmap_metadata m WHERE m.schema_name = $1 AND m.table_name = $2",
		schema, table).Scan(&s.gen, &s.prev, &s.starts))
	return s
}

// requireSameLists checks that both nodes have the same block list of q,
// of one generation, and returns it.
func requireSameLists(t *testing.T, q string) listState {
	t.Helper()
	a := readListState(t, pgCluster.Node1Pool, q)
	b := readListState(t, pgCluster.Node2Pool, q)
	require.Equal(t, a.starts, b.starts, "the nodes must have the same starts")
	require.True(t, a.gen.Equal(b.gen), "the nodes must have one generation")
	return a
}

// TestBlockmapUpdateSplitsGrownBlock adds to the last block of a table
// about 3.5 times the target block size of rows on both nodes. One split
// adds only one block to this small table, and one update must split the
// block as many times as needed, until the last block has at most twice the
// target size of rows, and leave no dirty block. The block lists must stay
// the same on both nodes and pass the check, and table-diff must find no
// difference.
func TestBlockmapUpdateSplitsGrownBlock(t *testing.T) {
	q := setupBlockmapTable(t, "bm_split_update", false)
	require.NoError(t, newTestBlockmapTableTask(q).Build())
	before := requireSameLists(t, q)
	require.Nil(t, before.prev, "build writes no split generation")
	growLastBlock(t, q, 3500)

	require.NoError(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Update())
	after := requireSameLists(t, q)
	require.GreaterOrEqual(t, len(after.starts), len(before.starts)+2, "update must split the grown block")
	require.LessOrEqual(t, rowsFrom(t, q, after.starts[len(after.starts)-1]), int64(2*1000),
		"update must split the grown block until no part has more than twice the block size of rows")
	differ, dirty := blockDiffers(t, q)
	require.Empty(t, differ, "the blocks of a split must have equal hashes on both nodes")
	require.Equal(t, []int64{0, 0}, dirty, "update must hash the blocks of its splits")
	require.NotNil(t, after.prev, "a split writes the generation it started from")
	require.True(t, after.gen.After(before.gen))
	require.NoError(t, checkTask(q, serviceN1, serviceN2).Check())
	filter, err := newTestBlockmapTableTask(q).Narrow()
	require.NoError(t, err)
	require.Equal(t, "FALSE", filter, "equal tables must have equal blocks after a split")
}

// rowsFrom returns the number of rows of q on node 1 with a key of at
// least start.
func rowsFrom(t *testing.T, q, start string) int64 {
	t.Helper()
	var rows int64
	require.NoError(t, pgCluster.Node1Pool.QueryRow(context.Background(),
		"SELECT count(*) FROM "+q+" WHERE index >= "+start).Scan(&rows))
	return rows
}

// TestBlockmapListenSplitsGrownBlock grows the last block of a table while
// blockmap listen runs. listen must split it on both nodes until the last
// block has at most twice the target block size of rows, so that no split
// is left when listen stops.
func TestBlockmapListenSplitsGrownBlock(t *testing.T) {
	q := setupBlockmapTable(t, "bm_split_listen", false)
	require.NoError(t, newTestBlockmapTableTask(q).Build())
	before := requireSameLists(t, q)
	stop := startListen(t, 200*time.Millisecond)
	growLastBlock(t, q, 3500)
	require.Eventually(t, func() bool {
		a := readListState(t, pgCluster.Node1Pool, q)
		b := readListState(t, pgCluster.Node2Pool, q)
		return len(a.starts) >= len(before.starts)+2 && a.gen.Equal(b.gen) &&
			rowsFrom(t, q, a.starts[len(a.starts)-1]) <= 2*1000
	}, 60*time.Second, 200*time.Millisecond, "listen did not split the grown block")
	stop()
	requireSameLists(t, q)
	require.NoError(t, checkTask(q, serviceN1, serviceN2).Check())
}

// makeUnfinishedSplit makes on node 1 the change of a split of the second
// block of q that did not reach node 2, and returns the block list before
// it.
func makeUnfinishedSplit(t *testing.T, q string) listState {
	t.Helper()
	before := requireSameLists(t, q)
	require.Greater(t, len(before.starts), 2)
	bt := blockTableOf(t, q)
	schema, table, _ := strings.Cut(q, ".")
	owner := before.starts[1]
	execOn(t, pgCluster.Node1Pool, "BEGIN; "+
		"INSERT INTO "+bt+" (s_1, dirty) VALUES ("+owner+" + 1, true); "+
		"UPDATE "+bt+" SET dirty = true, hash = NULL WHERE s_1 = "+owner+"; "+
		"UPDATE "+config.Get().BlockMap.SchemaName()+".ace_blockmap_metadata SET prev_generation = generation, "+
		"generation = generation + interval '1 second' WHERE schema_name = '"+schema+"' AND table_name = '"+table+"'; COMMIT")
	return before
}

// TestBlockmapUpdateFinishesSplit makes on node 1 the change of a split
// that did not reach node 2. table-diff and check must name node 2 and ask
// for listen or update, and update must finish the split on node 2.
func TestBlockmapUpdateFinishesSplit(t *testing.T) {
	q := setupBlockmapTable(t, "bm_split_finish", false)
	require.NoError(t, newTestBlockmapTableTask(q).Build())
	before := makeUnfinishedSplit(t, q)

	_, err := newTestBlockmapTableTask(q).Narrow()
	require.ErrorIs(t, err, blockmap.ErrNotOnAllNodes)
	require.ErrorContains(t, err, "did not finish on node(s) "+serviceN2)
	require.ErrorContains(t, err, "blockmap listen or blockmap update finishes it")
	require.ErrorContains(t, checkTask(q, serviceN1, serviceN2).Check(), "did not finish on node(s) "+serviceN2)

	require.NoError(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Update())
	after := requireSameLists(t, q)
	require.Len(t, after.starts, len(before.starts)+1)
	require.NoError(t, checkTask(q, serviceN1, serviceN2).Check())
	filter, err := newTestBlockmapTableTask(q).Narrow()
	require.NoError(t, err)
	require.Equal(t, "FALSE", filter)
}

// TestBlockmapListenFinishesSplit makes the change of a split that did not
// reach node 2 while blockmap listen runs. listen must finish the split on
// node 2 without a restart.
func TestBlockmapListenFinishesSplit(t *testing.T) {
	q := setupBlockmapTable(t, "bm_split_finish_listen", false)
	require.NoError(t, newTestBlockmapTableTask(q).Build())
	stop := startListen(t, 200*time.Millisecond)
	before := makeUnfinishedSplit(t, q)
	require.Eventually(t, func() bool {
		a := readListState(t, pgCluster.Node1Pool, q)
		b := readListState(t, pgCluster.Node2Pool, q)
		return a.gen.Equal(b.gen) && len(b.starts) == len(before.starts)+1
	}, 30*time.Second, 200*time.Millisecond, "listen did not finish the split")
	stop()
	requireSameLists(t, q)
	require.NoError(t, checkTask(q, serviceN1, serviceN2).Check())
}
