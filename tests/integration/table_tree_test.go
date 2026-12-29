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
