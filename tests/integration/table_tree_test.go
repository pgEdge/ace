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

	"github.com/jackc/pgx/v5/pgxpool"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tables of the tests of partitioned and inherited tables are in
// treeSchema, so that schema-diff sees only them. treeSchema2 has partitions
// whose parent is in treeSchema.
const (
	treeSchema  = "ace_trees"
	treeSchema2 = "ace_trees2"
)

// createTrees creates the two schemas on node 1 and node 2 and runs stmts on
// both nodes. S1 and S2 in a statement stand for the names of the schemas.
func createTrees(t *testing.T, stmts ...string) {
	t.Helper()
	ctx := context.Background()
	pools := []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool}
	drop := "DROP SCHEMA IF EXISTS " + treeSchema + ", " + treeSchema2 + " CASCADE"
	t.Cleanup(func() {
		for _, p := range pools {
			execOK(t, ctx, p, drop)
		}
		removeGlob(t, treeSchema+"*_diffs-*")
	})
	for _, p := range pools {
		all := append([]string{drop, "CREATE SCHEMA " + treeSchema, "CREATE SCHEMA " + treeSchema2}, stmts...)
		for _, s := range all {
			_, err := p.Exec(ctx, treeSQL(s))
			require.NoError(t, err, "statement: %s", s)
		}
	}
}

// treeSQL puts the names of the schemas in place of S1 and S2.
func treeSQL(sql string) string {
	return strings.NewReplacer("S1.", treeSchema+".", "S2.", treeSchema2+".").Replace(sql)
}

// onNode runs sql on one node only.
func onNode(t *testing.T, pool *pgxpool.Pool, sql string) {
	t.Helper()
	newSpockEnv().withRepairMode(t, context.Background(), pool, func(conn *pgxpool.Conn) {
		_, err := conn.Exec(context.Background(), treeSQL(sql))
		require.NoError(t, err, "statement: %s", sql)
	})
}

// partitionedTree is a partitioned table with two levels, a partition in
// another schema and a foreign partition. A partitioned table with a foreign
// partition cannot have a primary key, so each partition has its own.
var partitionedTree = []string{
	"CREATE EXTENSION IF NOT EXISTS file_fdw",
	"CREATE SERVER IF NOT EXISTS ace_test_csv FOREIGN DATA WRAPPER file_fdw",
	"COPY (SELECT 201, 'cold') TO '/tmp/ace_trees.csv' CSV",
	"CREATE TABLE S1.p (id int, val text) PARTITION BY RANGE (id)",
	"CREATE TABLE S1.p_1 PARTITION OF S1.p (PRIMARY KEY (id)) FOR VALUES FROM (0) TO (100)",
	"CREATE TABLE S1.p_2 PARTITION OF S1.p FOR VALUES FROM (100) TO (200) PARTITION BY RANGE (id)",
	"CREATE TABLE S1.p_2a PARTITION OF S1.p_2 (PRIMARY KEY (id)) FOR VALUES FROM (100) TO (150)",
	"CREATE TABLE S2.p_2b PARTITION OF S1.p_2 (PRIMARY KEY (id)) FOR VALUES FROM (150) TO (200)",
	"CREATE FOREIGN TABLE S1.p_cold PARTITION OF S1.p FOR VALUES FROM (200) TO (300) SERVER ace_test_csv OPTIONS (filename '/tmp/ace_trees.csv', format 'csv')",
	"INSERT INTO S1.p SELECT g, 'v' || g FROM generate_series(1, 199) g",
}

// repairFrom repairs the table of each result from node 1 and checks that the
// table is then the same on both nodes. results are the result directories of
// a run, and tables the full names of the tables that they must belong to.
func repairFrom(t *testing.T, results []string, tables ...string) {
	t.Helper()
	env := newSpockEnv()
	require.Len(t, results, len(tables))
	for _, dir := range results {
		stored, err := utils.OpenDiffResult(dir)
		require.NoError(t, err)
		table := stored.Manifest.Summary.Schema + "." + stored.Manifest.Summary.Table
		require.Contains(t, tables, table)
		require.NoError(t, env.newTableRepairTask(serviceN1, table, dir).Run(false))
	}
	for _, table := range tables {
		env.assertNoTableDiff(t, table)
	}
}

// TestPartitionNamesWithQuotes checks partitions whose names need quotes in
// SQL: they are compared, also by their block lists, and repaired.
func TestPartitionNamesWithQuotes(t *testing.T) {
	createTrees(t,
		"CREATE TABLE S1.q (id int PRIMARY KEY, val text) PARTITION BY RANGE (id)",
		`CREATE TABLE S1."q-2026" PARTITION OF S1.q FOR VALUES FROM (0) TO (100)`,
		`CREATE TABLE S1."q 'x' ""y"" $1" PARTITION OF S1.q FOR VALUES FROM (100) TO (200)`,
		"INSERT INTO S1.q SELECT g, 'v' || g FROM generate_series(0, 199) g")
	leaves := []string{treeSchema + ".q-2026", treeSchema + `.q 'x' "y" $1`}
	check := func() {
		t.Helper()
		onNode(t, pgCluster.Node2Pool, "UPDATE S1.q SET val = 'changed' WHERE id IN (10, 110)")
		code, s, _ := runACE(t, "table-diff", pgCluster.ClusterName, treeSchema+".q", "--nodes", twoNodes())
		require.Equal(t, utils.ExitDifferences, code, "failures: %+v", s.Failures)
		require.Equal(t, utils.RunCounts{Compared: 2, Different: 2}, s.Counts)
		repairFrom(t, s.Results, leaves...)
	}
	check()

	cleanupBlockmap(t, leaves[0])
	require.NoError(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Init())
	for _, leaf := range leaves {
		require.NoError(t, newTestBlockmapTableTask(leaf).Build())
	}
	check()
}

// TestPartitionedTableSkip checks that the name of a partitioned table in the
// skip list stands for its partitions, and the name of a partition for the
// partition only.
func TestPartitionedTableSkip(t *testing.T) {
	createTrees(t, append(partitionedTree, "CREATE TABLE S1.other (id int PRIMARY KEY)")...)
	for skip, compared := range map[string]int{"p": 1, "p_2": 2, "p_2a": 3} {
		code, s, _ := runACE(t, "schema-diff", pgCluster.ClusterName, treeSchema, "--nodes", twoNodes(), "--skip-tables", skip)
		assert.Equal(t, 0, code, "failures: %+v", s.Failures)
		assert.Equal(t, utils.RunCounts{Compared: compared, Identical: compared}, s.Counts, "skip %s", skip)
	}
}

// TestRowInAnotherPartition checks a row that each node stores in another
// partition: both partitions report it, and the repair of both results makes
// the nodes equal.
func TestRowInAnotherPartition(t *testing.T) {
	createTrees(t,
		"CREATE TABLE S1.m (id int, region int, val text, PRIMARY KEY (id, region)) PARTITION BY LIST (region)",
		"CREATE TABLE S1.m_1 PARTITION OF S1.m FOR VALUES IN (1)",
		"CREATE TABLE S1.m_2 PARTITION OF S1.m FOR VALUES IN (2)",
		"INSERT INTO S1.m SELECT g, 1 + g % 2, 'v' FROM generate_series(1, 20) g")
	onNode(t, pgCluster.Node2Pool, "UPDATE S1.m SET region = 3 - region WHERE id = 5")

	code, s, _ := runACE(t, "table-diff", pgCluster.ClusterName, treeSchema+".m", "--nodes", twoNodes())
	assert.Equal(t, utils.ExitDifferences, code, "failures: %+v", s.Failures)
	assert.Equal(t, utils.RunCounts{Compared: 2, Different: 2}, s.Counts)
	repairFrom(t, s.Results, treeSchema+".m_1", treeSchema+".m_2")
}

// TestTreesOfNodesDiffer checks tables that only one node has in its tree: a
// partition of node 1 only, and a table that is partitioned on node 1 and an
// ordinary table on node 2. They are missing, and nothing hides them.
func TestTreesOfNodesDiffer(t *testing.T) {
	createTrees(t,
		"CREATE TABLE S1.d (id int PRIMARY KEY, val text) PARTITION BY RANGE (id)",
		"CREATE TABLE S1.d_1 PARTITION OF S1.d FOR VALUES FROM (0) TO (100)",
		"INSERT INTO S1.d VALUES (1, 'v')")
	onNode(t, pgCluster.Node1Pool, "CREATE TABLE S1.d_2 PARTITION OF S1.d FOR VALUES FROM (100) TO (200)")
	onNode(t, pgCluster.Node1Pool, "CREATE TABLE S1.one (id int PRIMARY KEY) PARTITION BY RANGE (id)")
	onNode(t, pgCluster.Node1Pool, "CREATE TABLE S1.one_1 PARTITION OF S1.one DEFAULT")
	onNode(t, pgCluster.Node2Pool, "CREATE TABLE S1.one (id int PRIMARY KEY)")

	code, s, _ := runACE(t, "table-diff", pgCluster.ClusterName, treeSchema+".d", "--nodes", twoNodes())
	assert.Equal(t, utils.ExitDifferences, code, "failures: %+v", s.Failures)
	assert.Equal(t, utils.RunCounts{Compared: 1, Identical: 1, Missing: 1}, s.Counts)

	code, s, _ = runACE(t, "table-diff", pgCluster.ClusterName, treeSchema+".one", "--nodes", twoNodes())
	assert.Equal(t, utils.ExitDifferences, code, "failures: %+v", s.Failures)
	assert.Equal(t, utils.RunCounts{Missing: 2}, s.Counts)
}

// TestRepsetDiffPartitionNotInSet checks that repset-diff compares a partition
// that is not in the replication set.
func TestRepsetDiffPartitionNotInSet(t *testing.T) {
	ctx := context.Background()
	const repset = "ace_trees_rs"
	createTrees(t,
		"CREATE TABLE S1.r (id int PRIMARY KEY, val text) PARTITION BY RANGE (id)",
		"CREATE TABLE S1.r_1 PARTITION OF S1.r FOR VALUES FROM (0) TO (100)",
		"CREATE TABLE S1.r_2 PARTITION OF S1.r FOR VALUES FROM (100) TO (200)")
	pools := []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool}
	for _, p := range pools {
		execOK(t, ctx, p, "SELECT spock.repset_create($1)", repset)
		execOK(t, ctx, p, "SELECT spock.repset_add_table($1, $2, include_partitions := false)", repset, treeSchema+".r")
	}
	t.Cleanup(func() {
		for _, p := range pools {
			repsetRemoveTable(t, ctx, p, repset, treeSchema+".r")
			execOK(t, ctx, p, "SELECT spock.repset_drop($1)", repset)
		}
	})
	onNode(t, pgCluster.Node1Pool, "INSERT INTO S1.r VALUES (150, 'only on n1')")

	code, s, _ := runACE(t, "repset-diff", pgCluster.ClusterName, repset, "--nodes", twoNodes())
	assert.Equal(t, utils.ExitDifferences, code, "failures: %+v", s.Failures)
	assert.Equal(t, utils.RunCounts{Compared: 2, Identical: 1, Different: 1}, s.Counts)
}

// TestPartitionedTableBlockLists checks that a diff of a partitioned table and
// a diff of its schema use the block lists of the partitions.
func TestPartitionedTableBlockLists(t *testing.T) {
	createTrees(t,
		"CREATE TABLE S1.b (id int PRIMARY KEY, val text) PARTITION BY RANGE (id)",
		"CREATE TABLE S1.b_1 PARTITION OF S1.b FOR VALUES FROM (0) TO (20000)",
		"CREATE TABLE S1.b_2 PARTITION OF S1.b FOR VALUES FROM (20000) TO (40000)",
		"INSERT INTO S1.b SELECT g, 'v' || g FROM generate_series(0, 39999) g")
	leaves := []string{treeSchema + ".b_1", treeSchema + ".b_2"}
	cleanupBlockmap(t, leaves[0])
	require.NoError(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Init())
	for _, leaf := range leaves {
		require.NoError(t, newTestBlockmapTableTask(leaf).Build())
	}
	onNode(t, pgCluster.Node2Pool, "UPDATE S1.b SET val = 'changed' WHERE id = 30000")

	for _, args := range [][]string{{"table-diff", pgCluster.ClusterName, treeSchema + ".b"}, {"schema-diff", pgCluster.ClusterName, treeSchema}} {
		code, s, _ := runACE(t, append(args, "--nodes", twoNodes())...)
		require.Equal(t, utils.ExitDifferences, code, "%s: failures: %+v", args[0], s.Failures)
		require.Equal(t, utils.RunCounts{Compared: 2, Identical: 1, Different: 1}, s.Counts, args[0])
		require.Len(t, s.Results, 1, args[0])
		stored, err := utils.OpenDiffResult(s.Results[0])
		require.NoError(t, err)
		require.NotEmpty(t, stored.Manifest.Summary.TableFilter, "%s must read only the blocks that differ", args[0])
		require.Less(t, stored.Manifest.Summary.TotalRowsChecked, int64(5000), args[0])
	}
}
