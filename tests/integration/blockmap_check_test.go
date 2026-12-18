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
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/internal/consistency/blockmap"
	"github.com/pgedge/ace/pkg/config"
	"github.com/stretchr/testify/require"
)

// addBlockmapTable creates schema.table with the rows of the customers
// table on both nodes, outside replication, in a test where blockmap
// exists already.
func addBlockmapTable(t *testing.T, table string) string {
	t.Helper()
	ctx := context.Background()
	q := testSchema + "." + table
	for _, pool := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
		require.NoError(t, createTestTable(ctx, pool, testSchema, table))
		_, err := pool.Exec(ctx, "TRUNCATE "+q)
		require.NoError(t, err)
		_, err = pool.Exec(ctx, "INSERT INTO "+q+" SELECT * FROM "+testSchema+".customers")
		require.NoError(t, err)
	}
	t.Cleanup(func() {
		for _, pool := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
			_, _ = pool.Exec(context.Background(), "DROP TABLE IF EXISTS "+q)
		}
	})
	return q
}

// checkTask returns a blockmap check of table q, or of all tables for an
// empty q, on nodes.
func checkTask(q string, nodes ...string) *blockmap.Task {
	task := newTestBlockmapTask(nodes)
	task.QualifiedTableName = q
	return task
}

// execOn runs stmt on pool.
func execOn(t *testing.T, pool *pgxpool.Pool, stmt string) {
	t.Helper()
	_, err := pool.Exec(context.Background(), stmt)
	require.NoError(t, err)
}

// TestBlockmapMarksFirstBlock adds on node 2 a row with a key that is less
// than every key of the table, and so less than every start of the block
// list. The change must mark the block with the open start.
func TestBlockmapMarksFirstBlock(t *testing.T) {
	q := setupBlockmapTable(t, "bm_first_mark", false)
	require.NoError(t, newTestBlockmapTableTask(q).Build())
	execOn(t, pgCluster.Node2Pool, "INSERT INTO "+q+" SELECT (jsonb_populate_record(NULL::"+q+
		", to_jsonb(c) || '{\"index\": -5}')).* FROM "+q+" c WHERE index = (SELECT min(index) FROM "+q+")")
	require.NoError(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Update())
	differ, dirty := blockDiffers(t, q)
	require.Equal(t, []string{`{"s_1": null}`}, differ, "the key must mark the block with the open start")
	require.Equal(t, []int64{0, 0}, dirty)
}

// TestBlockmapRefusesOtherLayout checks that a block table without the
// comment of the current layout is not used: update and check refuse it,
// and table-diff gets an error that makes it compare the whole table.
func TestBlockmapRefusesOtherLayout(t *testing.T) {
	q := setupBlockmapTable(t, "bm_layout", false)
	require.NoError(t, newTestBlockmapTableTask(q).Build())
	execOn(t, pgCluster.Node1Pool, "COMMENT ON TABLE "+blockTableOf(t, q)+" IS NULL")
	err := newTestBlockmapTask([]string{serviceN1, serviceN2}).Update()
	require.ErrorIs(t, err, blockmap.ErrStaleBlockList)
	require.ErrorContains(t, err, "another layout")
	err = checkTask(q, serviceN1, serviceN2).Check()
	require.ErrorIs(t, err, blockmap.ErrStaleBlockList)
	require.ErrorContains(t, err, "another layout")
	_, err = newTestBlockmapTableTask(q).Narrow()
	require.ErrorIs(t, err, blockmap.ErrStaleBlockList)
	require.ErrorContains(t, err, "another layout")
}

// TestBlockmapRefusesOtherMetadataLayout checks that the commands that use
// the metadata table refuse a node where the metadata table has no comment
// of the current layout, and ask for teardown and init.
func TestBlockmapRefusesOtherMetadataLayout(t *testing.T) {
	q := setupBlockmapTable(t, "bm_meta_layout", false)
	require.NoError(t, newTestBlockmapTableTask(q).Build())
	metadata := config.Get().BlockMap.SchemaName() + ".ace_blockmap_metadata"
	var mark string
	require.NoError(t, pgCluster.Node2Pool.QueryRow(context.Background(),
		"SELECT obj_description($1::regclass, 'pg_class')", metadata).Scan(&mark))
	require.Contains(t, mark, "ace blockmap metadata, layout ")
	execOn(t, pgCluster.Node2Pool, "COMMENT ON TABLE "+metadata+" IS 'ace blockmap metadata, layout 00000000'")
	t.Cleanup(func() {
		execOn(t, pgCluster.Node2Pool, "COMMENT ON TABLE "+metadata+" IS '"+mark+"'")
	})
	err := newTestBlockmapTask([]string{serviceN1, serviceN2}).Update()
	require.ErrorContains(t, err, "node "+serviceN2+": the metadata table of blockmap has the layout 00000000")
	require.ErrorContains(t, err, "run blockmap teardown and blockmap init")
	err = checkTask(q, serviceN1, serviceN2).Check()
	require.ErrorContains(t, err, "layout 00000000")
}

// TestBlockmapBuildStoresBlockSize checks that build stores its block size
// and no generation of a split in the metadata of the table.
func TestBlockmapBuildStoresBlockSize(t *testing.T) {
	q := setupBlockmapTable(t, "bm_block_size", false)
	task := newTestBlockmapTableTask(q)
	task.BlockSize = 7
	require.NoError(t, task.Build())
	schema, table, _ := strings.Cut(q, ".")
	metadata := config.Get().BlockMap.SchemaName() + ".ace_blockmap_metadata"
	for _, pool := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
		var size int64
		var prev *time.Time
		require.NoError(t, pool.QueryRow(context.Background(),
			"SELECT block_size, prev_generation FROM "+metadata+" WHERE schema_name = $1 AND table_name = $2",
			schema, table).Scan(&size, &prev))
		require.Equal(t, int64(7), size)
		require.Nil(t, prev)
	}
}

// TestBlockmapCheckBetweenNodes changes one start of a block list on node 2
// and checks that blockmap check and table-diff report a structural error
// of that table only, also when most blocks are dirty or when a block list
// of another table cannot be used, and that a check of node 1 alone passes.
func TestBlockmapCheckBetweenNodes(t *testing.T) {
	good := setupBlockmapTable(t, "bm_check_good", false)
	bad := addBlockmapTable(t, "bm_check_bad")
	require.NoError(t, newTestBlockmapTableTask(good).Build())
	require.NoError(t, newTestBlockmapTableTask(bad).Build())
	require.NoError(t, checkTask(good, serviceN1, serviceN2).Check())
	require.NoError(t, checkTask("", serviceN1, serviceN2).Check())

	bt := blockTableOf(t, bad)
	execOn(t, pgCluster.Node2Pool, "UPDATE "+bt+" SET s_1 = s_1 + 1 WHERE s_1 = (SELECT max(s_1) FROM "+bt+")")

	err := checkTask("", serviceN1, serviceN2).Check()
	require.ErrorIs(t, err, blockmap.ErrStructure)
	require.ErrorContains(t, err, "1 of 2 tables failed the check")
	require.ErrorContains(t, err, "of "+bad+": after the same")
	require.NotContains(t, err.Error(), "of "+good+":")

	require.ErrorIs(t, checkTask(bad, serviceN1, serviceN2).Check(), blockmap.ErrStructure)
	_, err = newTestBlockmapTableTask(bad).Narrow()
	require.ErrorIs(t, err, blockmap.ErrStructure, "table-diff must stop on a structural error")
	execOn(t, pgCluster.Node1Pool, "UPDATE "+bt+" SET dirty = true")
	_, err = newTestBlockmapTableTask(bad).Narrow()
	require.ErrorIs(t, err, blockmap.ErrStructure, "too many dirty blocks must not hide a structural error")
	execOn(t, pgCluster.Node1Pool, "COMMENT ON TABLE "+blockTableOf(t, good)+" IS NULL")
	_, err = newTestBlockmapTableTask(bad).Narrow()
	require.ErrorIs(t, err, blockmap.ErrStructure, "a block list of another table that cannot be used must not hide a structural error")
	require.NoError(t, checkTask(bad, serviceN1).Check(), "the check of node 1 alone must pass")
}

// TestBlockmapCheckOnNode breaks the block list of one node in the ways
// that the block table normally does not allow, and checks that blockmap
// check reports each of them.
func TestBlockmapCheckOnNode(t *testing.T) {
	q := setupBlockmapTable(t, "bm_check_node", true)
	require.NoError(t, newTestBlockmapTableTask(q).Build())
	bt := blockTableOf(t, q)
	pool := pgCluster.Node1Pool
	execOn(t, pool, `DO $$DECLARE r record; BEGIN
		FOR r IN SELECT conname FROM pg_constraint WHERE conrelid = '`+bt+`'::regclass AND contype = 'c' LOOP
			EXECUTE format('ALTER TABLE `+bt+` DROP CONSTRAINT %I', r.conname);
		END LOOP;
		FOR r IN SELECT indexrelid::regclass AS i FROM pg_index WHERE indrelid = '`+bt+`'::regclass AND indisunique LOOP
			EXECUTE format('DROP INDEX %s', r.i);
		END LOOP; END$$`)

	last := " WHERE s_1 = (SELECT max(s_1) FROM " + bt + ")"
	execOn(t, pool, "INSERT INTO "+bt+" SELECT * FROM "+bt+last)
	require.ErrorContains(t, checkTask(q, serviceN1).Check(), "node "+serviceN1+" has more than one block that starts at")
	execOn(t, pool, "DELETE FROM "+bt+last)

	execOn(t, pool, "UPDATE "+bt+" SET s_2 = NULL"+last)
	require.ErrorContains(t, checkTask(q, serviceN1, serviceN2).Check(), "only some NULL columns in its start")
	execOn(t, pool, "DELETE FROM "+bt+" WHERE s_1 IS NOT NULL AND s_2 IS NULL")

	execOn(t, pool, "INSERT INTO "+bt+" (hash) VALUES (NULL)")
	require.ErrorContains(t, checkTask(q, serviceN1, serviceN2).Check(), "node "+serviceN1+" has more than one block with the open start")

	execOn(t, pool, "DELETE FROM "+bt+" WHERE s_1 IS NULL")
	err := checkTask(q, serviceN1, serviceN2).Check()
	require.ErrorIs(t, err, blockmap.ErrStructure)
	require.ErrorContains(t, err, "node "+serviceN1+" has no block with the open start")
}

// TestBlockmapCheckStaleTables gives the block tables of two tables on
// node 1 another layout. A check of a third table must pass, a check of one
// of the two must fail, and a check of all tables must name both of them
// and not the third one.
func TestBlockmapCheckStaleTables(t *testing.T) {
	good := setupBlockmapTable(t, "bm_check_stale_good", false)
	stale1 := addBlockmapTable(t, "bm_check_stale_1")
	stale2 := addBlockmapTable(t, "bm_check_stale_2")
	for _, q := range []string{good, stale1, stale2} {
		require.NoError(t, newTestBlockmapTableTask(q).Build())
	}
	for _, q := range []string{stale1, stale2} {
		execOn(t, pgCluster.Node1Pool, "COMMENT ON TABLE "+blockTableOf(t, q)+" IS NULL")
	}

	require.NoError(t, checkTask(good, serviceN1, serviceN2).Check(),
		"a block list of another table must not stop the check")

	err := checkTask(stale1, serviceN1, serviceN2).Check()
	require.ErrorIs(t, err, blockmap.ErrStaleBlockList)
	require.ErrorContains(t, err, "another layout")

	err = checkTask("", serviceN1, serviceN2).Check()
	require.ErrorIs(t, err, blockmap.ErrStaleBlockList)
	require.ErrorContains(t, err, "2 of 3 tables failed the check")
	require.ErrorContains(t, err, "block table of "+stale1+" on node "+serviceN1)
	require.ErrorContains(t, err, "block table of "+stale2+" on node "+serviceN1)
	require.NotContains(t, err.Error(), good)
}
