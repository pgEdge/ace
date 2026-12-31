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
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/internal/cli"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/logger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// exitSchema holds the tables of the exit code tests, so that schema-diff
// sees only them.
const exitSchema = "exit_codes"

// summaryTimes returns the summary files in the working directory with the
// time of their last change.
func summaryTimes(t *testing.T) map[string]time.Time {
	t.Helper()
	files, err := filepath.Glob("*" + utils.RunSummarySuffix)
	require.NoError(t, err)
	out := make(map[string]time.Time, len(files))
	for _, f := range files {
		info, err := os.Stat(f)
		require.NoError(t, err)
		out[f] = info.ModTime()
	}
	return out
}

// runACE runs the ace command line with args in this process, as the ace
// program does, and returns the exit code, the run summary that the command
// wrote and the path of the summary. The run must write exactly one summary,
// and its exit code must be the one in the summary.
func runACE(t *testing.T, args ...string) (int, utils.RunSummary, string) {
	t.Helper()
	before := summaryTimes(t)
	err := cli.SetupCLI("test").Run(context.Background(), append([]string{"ace"}, args...))
	code := utils.ExitCodeOf(err)

	var written []string
	for f, mod := range summaryTimes(t) {
		if old, ok := before[f]; !ok || !old.Equal(mod) {
			written = append(written, f)
		}
	}
	require.Len(t, written, 1, "ace %s must write one run summary (error: %v)", strings.Join(args, " "), err)
	t.Cleanup(func() { removeFile(t, written[0]) })

	data, rerr := os.ReadFile(written[0])
	require.NoError(t, rerr)
	var s utils.RunSummary
	require.NoError(t, json.Unmarshal(data, &s), "parse %s", written[0])
	require.Equal(t, code, s.ExitCode, "exit code and summary of ace %s (error: %v)", strings.Join(args, " "), err)
	return code, s, written[0]
}

// createExitTable creates exitSchema.name on node 1 and node 2 with rows
// 1..10, and adds the rows extraOnN1 on node 1 only. Without withKey, the
// table has no primary key.
func createExitTable(t *testing.T, name string, withKey bool, extraOnN1 ...int) string {
	t.Helper()
	ctx := context.Background()
	qualified := exitSchema + "." + name
	key := ""
	if withKey {
		key = " PRIMARY KEY"
	}
	for _, p := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
		execOK(t, ctx, p, fmt.Sprintf("CREATE TABLE %s (id int%s, val text)", qualified, key))
		execOK(t, ctx, p, fmt.Sprintf("INSERT INTO %s SELECT g, 'v' || g FROM generate_series(1, 10) g", qualified))
	}
	for _, id := range extraOnN1 {
		execOK(t, ctx, pgCluster.Node1Pool, fmt.Sprintf("INSERT INTO %s VALUES (%d, 'only on n1')", qualified, id))
	}
	t.Cleanup(func() {
		for _, p := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
			execOK(t, ctx, p, "DROP TABLE IF EXISTS "+qualified+" CASCADE")
		}
		removeDiffResults(t, qualified)
	})
	return qualified
}

// createExitSchema creates exitSchema on node 1 and node 2.
func createExitSchema(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	for _, p := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
		execOK(t, ctx, p, "CREATE SCHEMA IF NOT EXISTS "+exitSchema)
	}
	t.Cleanup(func() {
		for _, p := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
			execOK(t, ctx, p, "DROP SCHEMA IF EXISTS "+exitSchema+" CASCADE")
		}
	})
}

func twoNodes() string { return serviceN1 + "," + serviceN2 }

// TestExitCodesTableDiff checks the exit code and the summary of table-diff,
// blockmap table-diff and table-rerun for each outcome.
func TestExitCodesTableDiff(t *testing.T) {
	ctx := context.Background()
	createExitSchema(t)
	same := createExitTable(t, "td_same", true)
	differ := createExitTable(t, "td_differ", true, 11, 12)

	code, s, _ := runACE(t, "table-diff", pgCluster.ClusterName, same, "--nodes", twoNodes())
	assert.Equal(t, 0, code)
	assert.Equal(t, "table-diff", s.Command)
	assert.Equal(t, same, s.Target)
	assert.Equal(t, utils.RunIdentical, s.Status)
	assert.Equal(t, utils.RunCounts{Compared: 1, Identical: 1}, s.Counts)
	require.NotNil(t, s.RowsDifferent)
	assert.Zero(t, *s.RowsDifferent)
	assert.Empty(t, s.Results)
	assert.Empty(t, s.Failures)

	code, s, path := runACE(t, "table-diff", pgCluster.ClusterName, differ, "--nodes", twoNodes())
	assert.Equal(t, utils.ExitDifferences, code)
	assert.Equal(t, utils.RunDifferences, s.Status)
	assert.Equal(t, utils.RunCounts{Compared: 1, Different: 1}, s.Counts)
	require.NotNil(t, s.RowsDifferent)
	assert.EqualValues(t, 2, *s.RowsDifferent)
	require.Len(t, s.Results, 1)
	assert.DirExists(t, s.Results[0])
	assert.Equal(t, s.Results[0]+utils.RunSummarySuffix, path, "the summary is named after the result directory")
	diffDir := s.Results[0]

	code, s, _ = runACE(t, "blockmap", "table-diff", pgCluster.ClusterName, differ, "--nodes", twoNodes())
	assert.Equal(t, utils.ExitDifferences, code)
	assert.Equal(t, "blockmap table-diff", s.Command)

	code, s, _ = runACE(t, "table-diff", pgCluster.ClusterName, exitSchema+".no_such_table", "--nodes", twoNodes())
	assert.Equal(t, 1, code)
	assert.Equal(t, utils.RunError, s.Status)
	assert.Equal(t, utils.RunCounts{Failed: 1}, s.Counts)
	require.Len(t, s.Failures, 1)
	assert.Equal(t, exitSchema+".no_such_table", s.Failures[0].Object)
	assert.NotEmpty(t, s.Failures[0].Message)

	code, s, _ = runACE(t, "table-rerun", pgCluster.ClusterName, "--diff-file", diffDir, "--nodes", twoNodes())
	assert.Equal(t, utils.ExitDifferences, code)
	assert.Equal(t, "table-rerun", s.Command)
	assert.Equal(t, utils.RunCounts{Compared: 1, Different: 1}, s.Counts)

	for _, id := range []int{11, 12} {
		execOK(t, ctx, pgCluster.Node2Pool, fmt.Sprintf("INSERT INTO %s VALUES (%d, 'only on n1')", differ, id))
	}
	code, s, _ = runACE(t, "table-rerun", pgCluster.ClusterName, "--diff-file", diffDir, "--nodes", twoNodes())
	assert.Equal(t, 0, code)
	assert.Equal(t, utils.RunIdentical, s.Status)
}

// TestQuietTableDiff checks that --quiet leaves only warnings and errors in the
// log, and that the path of the result of a diff is one of them.
func TestQuietTableDiff(t *testing.T) {
	old := logger.Log.GetLevel()
	t.Cleanup(func() { logger.SetLevel(old) })
	createExitSchema(t)
	same := createExitTable(t, "quiet_same", true)
	differ := createExitTable(t, "quiet_differ", true, 11)

	run := func(table string, flags ...string) (log string, s utils.RunSummary) {
		args := append([]string{"table-diff", pgCluster.ClusterName, table, "--nodes", twoNodes()}, flags...)
		log = captureLog(t, func() { _, s, _ = runACE(t, args...) })
		return log, s
	}

	log, _ := run(same)
	assert.Contains(t, log, "TABLES MATCH")

	log, s := run(same, "--quiet")
	assert.Equal(t, utils.RunIdentical, s.Status)
	assert.NotContains(t, log, "INFO")

	log, s = run(differ, "--quiet")
	assert.Equal(t, utils.RunDifferences, s.Status)
	assert.NotContains(t, log, "INFO")
	require.Len(t, s.Results, 1)
	assert.Contains(t, log, "Diff written to "+s.Results[0])
}

// TestExitCodesSchemaDiff checks the exit code and the summary of
// schema-diff: a table that cannot be compared makes the result partial,
// differences come next, and without both the schemas are identical.
func TestExitCodesSchemaDiff(t *testing.T) {
	ctx := context.Background()
	createExitSchema(t)
	createExitTable(t, "sd_same", true)
	createExitTable(t, "sd_differ", true, 11)
	createExitTable(t, "sd_nopk", false)

	code, s, _ := runACE(t, "schema-diff", pgCluster.ClusterName, exitSchema, "--nodes", twoNodes())
	assert.Equal(t, utils.ExitIncomplete, code)
	assert.Equal(t, utils.RunPartial, s.Status)
	assert.Equal(t, utils.RunCounts{Compared: 2, Identical: 1, Different: 1, Failed: 1}, s.Counts)
	require.Len(t, s.Failures, 1)
	assert.Equal(t, exitSchema+".sd_nopk", s.Failures[0].Object)
	require.NotNil(t, s.RowsDifferent)
	assert.EqualValues(t, 1, *s.RowsDifferent)
	assert.Len(t, s.Results, 1)

	code, s, _ = runACE(t, "schema-diff", pgCluster.ClusterName, exitSchema, "--nodes", twoNodes(),
		"--skip-tables", "sd_nopk")
	assert.Equal(t, utils.ExitDifferences, code)
	assert.Equal(t, utils.RunCounts{Compared: 2, Identical: 1, Different: 1}, s.Counts)

	code, s, _ = runACE(t, "schema-diff", pgCluster.ClusterName, exitSchema, "--nodes", twoNodes(),
		"--skip-tables", "sd_nopk,sd_differ")
	assert.Equal(t, 0, code)
	assert.Equal(t, utils.RunIdentical, s.Status)

	// A table that exists on node 1 only is a difference, unless the skip
	// list names it.
	onlyN1 := exitSchema + ".sd_only_n1"
	execOK(t, ctx, pgCluster.Node1Pool, "CREATE TABLE "+onlyN1+" (id int PRIMARY KEY)")
	t.Cleanup(func() { execOK(t, ctx, pgCluster.Node1Pool, "DROP TABLE IF EXISTS "+onlyN1+" CASCADE") })
	code, s, _ = runACE(t, "schema-diff", pgCluster.ClusterName, exitSchema, "--nodes", twoNodes(),
		"--skip-tables", "sd_nopk,sd_differ")
	assert.Equal(t, utils.ExitDifferences, code)
	assert.Equal(t, utils.RunCounts{Compared: 1, Identical: 1, Missing: 1}, s.Counts)
	code, s, _ = runACE(t, "schema-diff", pgCluster.ClusterName, exitSchema, "--nodes", twoNodes(),
		"--skip-tables", "sd_nopk,sd_differ,sd_only_n1")
	assert.Equal(t, 0, code)
	assert.Equal(t, utils.RunCounts{Compared: 1, Identical: 1}, s.Counts)

	// --ddl-only compares which objects each node has.
	execOK(t, ctx, pgCluster.Node1Pool, "CREATE VIEW "+exitSchema+".sd_view AS SELECT 1 AS one")
	code, s, _ = runACE(t, "schema-diff", pgCluster.ClusterName, exitSchema, "--nodes", twoNodes(), "--ddl-only",
		"--skip-tables", "sd_only_n1")
	// The three tables and the two primary key indexes are on both nodes;
	// the view is on node 1 only. The skipped table and its index on node 1
	// are not counted.
	assert.Equal(t, utils.ExitDifferences, code, "failures: %+v", s.Failures)
	assert.Equal(t, utils.RunCounts{Compared: 5, Identical: 5, Missing: 1}, s.Counts)
	assert.Nil(t, s.RowsDifferent, "--ddl-only compares no rows")
}

// TestExitCodesRepsetDiff checks the exit code and the summary of
// repset-diff: a table that cannot be compared makes the result partial,
// and without it the differences decide.
func TestExitCodesRepsetDiff(t *testing.T) {
	ctx := context.Background()
	const repset = "exit_codes_rs"
	createExitSchema(t)
	same := createExitTable(t, "rs_same", true)
	differ := createExitTable(t, "rs_differ", true, 11)
	nopk := createExitTable(t, "rs_nopk", false)
	tables := []string{same, differ, nopk}
	pools := []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool}
	for _, p := range pools {
		// A set that replicates no UPDATE and no DELETE accepts a table
		// without a primary key.
		execOK(t, ctx, p, "SELECT spock.repset_create($1, replicate_update := false, replicate_delete := false)", repset)
		for _, table := range tables {
			execOK(t, ctx, p, "SELECT spock.repset_add_table($1, $2)", repset, table)
		}
	}
	t.Cleanup(func() {
		for _, p := range pools {
			for _, table := range tables {
				repsetRemoveTable(t, ctx, p, repset, table)
			}
			execOK(t, ctx, p, "SELECT spock.repset_drop($1)", repset)
		}
	})

	// repset-diff takes the tables of the set on the nodes that have the
	// set, and compares them on every node.
	code, s, _ := runACE(t, "repset-diff", pgCluster.ClusterName, repset)
	assert.Equal(t, utils.ExitIncomplete, code, "failures: %+v", s.Failures)
	assert.Equal(t, "repset-diff", s.Command)
	assert.Equal(t, utils.RunPartial, s.Status)
	assert.Equal(t, utils.RunCounts{Compared: 2, Identical: 1, Different: 1, Failed: 1}, s.Counts)
	require.Len(t, s.Failures, 1)
	assert.Equal(t, nopk, s.Failures[0].Object)

	code, s, _ = runACE(t, "repset-diff", pgCluster.ClusterName, repset, "--skip-tables", nopk)
	assert.Equal(t, utils.ExitDifferences, code, "failures: %+v", s.Failures)
	assert.Equal(t, utils.RunDifferences, s.Status)
	assert.Equal(t, utils.RunCounts{Compared: 2, Identical: 1, Different: 1}, s.Counts)

	// A table of the set that node 2 does not have is missing, not failed.
	onlyN1 := exitSchema + ".rs_only_n1"
	execOK(t, ctx, pgCluster.Node1Pool, "CREATE TABLE "+onlyN1+" (id int PRIMARY KEY, val text)")
	execOK(t, ctx, pgCluster.Node1Pool, "SELECT spock.repset_add_table($1, $2)", repset, onlyN1)
	t.Cleanup(func() {
		repsetRemoveTable(t, ctx, pgCluster.Node1Pool, repset, onlyN1)
		execOK(t, ctx, pgCluster.Node1Pool, "DROP TABLE IF EXISTS "+onlyN1+" CASCADE")
	})
	code, s, _ = runACE(t, "repset-diff", pgCluster.ClusterName, repset, "--skip-tables", nopk)
	assert.Equal(t, utils.ExitDifferences, code, "failures: %+v", s.Failures)
	assert.Equal(t, utils.RunCounts{Compared: 2, Identical: 1, Different: 1, Missing: 1}, s.Counts)
	assert.Empty(t, s.Failures)

	// A skipped table is not missing, also when node 2 does not have it.
	code, s, _ = runACE(t, "repset-diff", pgCluster.ClusterName, repset, "--skip-tables", nopk+","+onlyN1)
	assert.Equal(t, utils.ExitDifferences, code, "failures: %+v", s.Failures)
	assert.Equal(t, utils.RunCounts{Compared: 2, Identical: 1, Different: 1}, s.Counts)
}

// TestExitCodesSpockDiff checks the exit code and the summary of spock-diff
// on a cluster whose nodes have the same replication rules.
func TestExitCodesSpockDiff(t *testing.T) {
	code, s, _ := runACE(t, "spock-diff", pgCluster.ClusterName, "--nodes", twoNodes())
	t.Cleanup(func() { removeGlob(t, "spock_diffs-*") })
	assert.Equal(t, 0, code)
	assert.Equal(t, "spock-diff", s.Command)
	assert.Equal(t, utils.RunCounts{Compared: 1, Identical: 1}, s.Counts)
	assert.Nil(t, s.RowsDifferent, "spock-diff compares no rows")
}

// TestQuietSpockDiff checks that spock-diff --quiet logs the path of its file
// only when the nodes differ.
func TestQuietSpockDiff(t *testing.T) {
	ctx := context.Background()
	old := logger.Log.GetLevel()
	t.Cleanup(func() {
		logger.SetLevel(old)
		removeGlob(t, "spock_diffs-*")
	})
	createExitSchema(t)
	table := createExitTable(t, "quiet_spock", true)
	run := func() (log string, s utils.RunSummary) {
		log = captureLog(t, func() {
			_, s, _ = runACE(t, "spock-diff", pgCluster.ClusterName, "--nodes", twoNodes(), "--quiet")
		})
		return log, s
	}

	log, s := run()
	assert.Equal(t, utils.RunIdentical, s.Status)
	assert.NotContains(t, log, "written to")

	execOK(t, ctx, pgCluster.Node1Pool, fmt.Sprintf("SELECT spock.repset_add_table('default', '%s')", table))
	log, s = run()
	assert.Equal(t, utils.RunDifferences, s.Status)
	require.Len(t, s.Results, 1)
	assert.Contains(t, log, "Diff report written to "+s.Results[0])
}

// TestExitCodesMtreeDiff checks the exit code and the summary of mtree
// table-diff, also when the run does not read the changes of CDC and its
// result is partial.
func TestExitCodesMtreeDiff(t *testing.T) {
	createExitSchema(t)
	differ := createExitTable(t, "mt_differ", true, 11)

	task := newTestMerkleTreeTask(t, differ, []string{serviceN1, serviceN2})
	require.NoError(t, task.RunChecks(false))
	require.NoError(t, task.MtreeInit())
	t.Cleanup(func() {
		if err := task.MtreeTeardown(); err != nil {
			t.Errorf("MtreeTeardown failed during cleanup: %v", err)
		}
	})
	require.NoError(t, task.BuildMtree())

	code, s, _ := runACE(t, "mtree", "table-diff", pgCluster.ClusterName, differ, "--nodes", twoNodes())
	assert.Equal(t, utils.ExitDifferences, code)
	assert.Equal(t, "mtree table-diff", s.Command)
	assert.Equal(t, utils.RunCounts{Compared: 1, Different: 1}, s.Counts)
	require.NotNil(t, s.RowsDifferent)
	assert.EqualValues(t, 1, *s.RowsDifferent)

	// While mtree listen holds the table, table-diff does not read the
	// changes of CDC and compares the trees as they are.
	listen := newTestMerkleTreeTask(t, differ, []string{serviceN1, serviceN2})
	listen.Mode = "listen"
	require.NoError(t, listen.Validate())
	require.NoError(t, listen.HoldTables())
	t.Cleanup(listen.ReleaseTables)

	code, s, _ = runACE(t, "mtree", "table-diff", pgCluster.ClusterName, differ, "--nodes", twoNodes())
	assert.Equal(t, utils.ExitIncomplete, code)
	assert.Equal(t, utils.RunPartial, s.Status)
	assert.Equal(t, utils.RunCounts{Compared: 1, Different: 1}, s.Counts)
	require.Len(t, s.Failures, 1)
	assert.Equal(t, differ, s.Failures[0].Object)
}

// TestQuietMtree checks that --quiet leaves only warnings and errors in the
// whole output of the mtree commands, and that their progress is in the log
// without it.
func TestQuietMtree(t *testing.T) {
	ctx := context.Background()
	old := logger.Log.GetLevel()
	t.Cleanup(func() { logger.SetLevel(old) })
	createExitSchema(t)
	table := createExitTable(t, "quiet_mtree", true)

	run := func(args ...string) string {
		args = append(append([]string{"ace", "mtree"}, args...), "--nodes", twoNodes())
		return captureOutput(t, func() {
			require.NoError(t, cli.SetupCLI("test").Run(ctx, args))
		})
	}
	requireQuiet := func(output string) {
		t.Helper()
		for _, line := range strings.Split(strings.TrimSpace(output), "\n") {
			if line != "" {
				require.Regexp(t, "WARN|ERRO", line)
			}
		}
	}

	t.Cleanup(func() { run("teardown", pgCluster.ClusterName, "--quiet") })
	requireQuiet(run("init", pgCluster.ClusterName, "--quiet"))
	requireQuiet(run("build", pgCluster.ClusterName, table, "--quiet"))

	addRow := func(id int) {
		for _, p := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
			execOK(t, ctx, p, fmt.Sprintf("INSERT INTO %s VALUES (%d, 'new')", table, id))
		}
	}
	addRow(11)
	requireQuiet(run("update", pgCluster.ClusterName, table, "--quiet"))
	addRow(12)
	require.Contains(t, run("update", pgCluster.ClusterName, table), "INFO Updating Merkle tree on node")

	t.Cleanup(func() { removeGlob(t, "*quiet_mtree_diffs-*") })
	requireQuiet(run("table-diff", pgCluster.ClusterName, table, "--quiet"))
}
