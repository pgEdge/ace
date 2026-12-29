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
	"github.com/pgedge/ace/internal/consistency/repair"
	"github.com/stretchr/testify/require"
)

// newThreeNodeEnv returns the test environment with a cluster of three nodes.
func newThreeNodeEnv(t *testing.T) *testEnv {
	t.Helper()
	env := newSpockEnv()
	env.ClusterName = writeThreeNodeClusterConfig(t, env)
	return env
}

// threeNodeTable creates a table with the columns id, a and b on the three
// nodes and loads the rows of each node in repair mode, so that nothing is
// replicated. It returns the qualified table name.
func threeNodeTable(t *testing.T, env *testEnv, name string, rows ...[]string) string {
	t.Helper()
	ctx := context.Background()
	table := fmt.Sprintf("%s.%s", testSchema, name)
	pools := []*pgxpool.Pool{env.N1Pool, env.N2Pool, env.N3Pool}
	t.Cleanup(func() {
		for _, pool := range pools {
			repsetRemoveTable(t, ctx, pool, "default", table)
			execOK(t, ctx, pool, "DROP TABLE IF EXISTS "+table+" CASCADE") // nosemgrep
		}
		removeDiffResults(t, table)
	})
	for _, pool := range pools {
		_, err := pool.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id int PRIMARY KEY, a text, b text)", table)) // nosemgrep
		require.NoError(t, err)
		_, err = pool.Exec(ctx, "SELECT spock.repset_add_table('default', $1)", table)
		require.NoError(t, err)
	}
	for i, nodeRows := range rows {
		if len(nodeRows) > 0 {
			execInRepairMode(t, ctx, env, pools[i], fmt.Sprintf("INSERT INTO %s VALUES %s", table, strings.Join(nodeRows, ", ")))
		}
	}
	return table
}

// execInRepairMode runs sql on a node in one transaction in repair mode.
func execInRepairMode(t *testing.T, ctx context.Context, env *testEnv, pool *pgxpool.Pool, sql string) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	env.withRepairModeTx(t, ctx, tx, func() {
		_, err := tx.Exec(ctx, sql) // nosemgrep
		require.NoError(t, err)
	})
	require.NoError(t, tx.Commit(ctx))
}

// abRows returns the rows of a table with the columns id, a and b as
// "id:a:b" texts, with "-" for a NULL.
func abRows(t *testing.T, pool *pgxpool.Pool, table string) []string {
	t.Helper()
	var out []string
	err := pool.QueryRow(context.Background(),
		"SELECT coalesce(array_agg(concat_ws(':', id, coalesce(a, '-'), coalesce(b, '-')) ORDER BY id), '{}') FROM "+table).Scan(&out) // nosemgrep
	require.NoError(t, err)
	return out
}

// failedOps returns the failed row operations of task as "node:operation:id".
func failedOps(task *repair.TableRepairTask) []string {
	var out []string
	for _, f := range task.FailedOps {
		out = append(out, fmt.Sprintf("%s:%s:%v", f.Node, f.Operation, f.Key["id"]))
	}
	return out
}

// changesOfReport runs task with a report and returns the changes of the
// report by node, and the error of the run.
func changesOfReport(t *testing.T, task *repair.TableRepairTask) (map[string]map[string]any, error) {
	t.Helper()
	task.GenerateReport = true
	before, err := filepath.Glob("reports/*/*.json")
	require.NoError(t, err)
	known := make(map[string]bool)
	for _, f := range before {
		known[f] = true
	}
	runErr := task.Run(false)
	after, err := filepath.Glob("reports/*/*.json")
	require.NoError(t, err)
	var report struct {
		Changes map[string]map[string]any `json:"changes"`
	}
	for _, f := range after {
		if known[f] {
			continue
		}
		data, err := os.ReadFile(f)
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal(data, &report))
		require.NoError(t, os.Remove(f))
	}
	require.NotNil(t, report.Changes, "the run wrote no report")
	return report.Changes, runErr
}

// TestTableRepairBidirectionalThreeNodes checks --bidirectional on a diff of
// three nodes, without a source of truth. Key 1 is on n2 and n3 with the same
// values, so both of their pairs with n1 give the same insert, and n1 must
// get it once. Key 2 is on n2 and n3 with different values: n1 must not get
// any of them. Key 3 is only on n1.
func TestTableRepairBidirectionalThreeNodes(t *testing.T) {
	env := newThreeNodeEnv(t)
	nodes := []string{env.ServiceN1, env.ServiceN2, env.ServiceN3}

	t.Run("same_rows", func(t *testing.T) {
		table := threeNodeTable(t, env, "ace_bidir3_same",
			[]string{"(3, 'c', NULL)"}, []string{"(1, 'a', NULL)"}, []string{"(1, 'a', NULL)"})
		diffFile := env.runTableDiff(t, table, nodes)

		dryRun := env.newTableRepairTask("", table, diffFile)
		dryRun.Bidirectional, dryRun.DryRun = true, true
		output := captureOutput(t, func() { require.NoError(t, dryRun.Run(false)) })
		require.Contains(t, output, "Node "+env.ServiceN1+": Would INSERT 1 rows, UPDATE 0 rows and DELETE 0 rows.")

		task := env.newTableRepairTask("", table, diffFile)
		task.Bidirectional = true
		changes, err := changesOfReport(t, task)
		require.NoError(t, err)
		require.Empty(t, task.FailedOps)
		for _, pool := range []*pgxpool.Pool{env.N1Pool, env.N2Pool, env.N3Pool} {
			require.Equal(t, []string{"1:a:-", "3:c:-"}, abRows(t, pool, table))
		}
		require.Len(t, changes, 3, "the report has one entry for each node")
		for _, node := range nodes {
			require.Len(t, changes[node]["inserted_rows"], 1, "rows inserted on %s", node)
		}
	})

	t.Run("different_rows", func(t *testing.T) {
		table := threeNodeTable(t, env, "ace_bidir3_conflict",
			[]string{"(3, 'c', NULL)"}, []string{"(1, 'a', NULL)", "(2, 'x', NULL)"}, []string{"(1, 'a', NULL)", "(2, 'y', NULL)"})
		diffFile := env.runTableDiff(t, table, nodes)

		task := env.newTableRepairTask("", table, diffFile)
		task.Bidirectional = true
		require.Error(t, task.Run(false))
		require.Equal(t, []string{env.ServiceN1 + ":conflict:2"}, failedOps(task))
		require.Equal(t, []string{"1:a:-", "3:c:-"}, abRows(t, env.N1Pool, table))
		require.Equal(t, []string{"1:a:-", "2:x:-", "3:c:-"}, abRows(t, env.N2Pool, table))
		require.Equal(t, []string{"1:a:-", "2:y:-", "3:c:-"}, abRows(t, env.N3Pool, table))
	})
}

// TestTableRepairOriginOfReplicatedRow checks --bidirectional with
// --preserve-origin for a row that was written on n2, replicated to n3 and
// lost on n1. The diff has an origin only for the row of n3, and n1 must get
// the row with this origin. The commit timestamp is not checked: repair keeps
// it only if the node that it asks for the LSN of the origin knows it.
func TestTableRepairOriginOfReplicatedRow(t *testing.T) {
	env := newThreeNodeEnv(t)
	ctx := context.Background()
	table := threeNodeTable(t, env, "ace_origin3")
	_, err := env.N2Pool.Exec(ctx, "INSERT INTO "+table+" VALUES (1, 'a', NULL)") // nosemgrep
	require.NoError(t, err)
	for _, pool := range []*pgxpool.Pool{env.N1Pool, env.N3Pool} {
		assertEventually(t, 30*time.Second, func() error {
			if n := len(abRows(t, pool, table)); n != 1 {
				return fmt.Errorf("%d rows", n)
			}
			return nil
		})
	}
	execInRepairMode(t, ctx, env, env.N1Pool, "DELETE FROM "+table)

	diffFile := env.runTableDiff(t, table, []string{env.ServiceN1, env.ServiceN2, env.ServiceN3})
	task := env.newTableRepairTask("", table, diffFile)
	task.Bidirectional, task.PreserveOrigin = true, true
	require.NoError(t, task.Run(false))
	require.Equal(t, []string{"1:a:-"}, abRows(t, env.N1Pool, table))
	require.Equal(t, "node_n2", getReplicationOrigin(t, ctx, env.N1Pool, table, 1))
}

// TestTableRepairFixNullsThreeNodes checks --fix-nulls on a diff of three
// nodes. Row 1 of n1 has two NULLs, and n2 and n3 each have the value of one
// of them: one update sets both. Row 2 of n1 has a NULL for which n2 and n3
// have different values, so it stays as it is and is reported.
func TestTableRepairFixNullsThreeNodes(t *testing.T) {
	env := newThreeNodeEnv(t)
	table := threeNodeTable(t, env, "ace_fix_nulls3",
		[]string{"(1, NULL, NULL)", "(2, NULL, 'q')"},
		[]string{"(1, 'a', NULL)", "(2, 'x', 'q')"},
		[]string{"(1, NULL, 'b')", "(2, 'y', 'q')"})
	diffFile := env.runTableDiff(t, table, []string{env.ServiceN1, env.ServiceN2, env.ServiceN3})

	task := env.newTableRepairTask("", table, diffFile)
	task.FixNulls = true
	changes, err := changesOfReport(t, task)
	require.Error(t, err)
	require.Equal(t, []string{env.ServiceN1 + ":conflict:2"}, failedOps(task))
	require.Equal(t, []string{"1:a:b", "2:-:q"}, abRows(t, env.N1Pool, table))
	require.Equal(t, []string{"1:a:b", "2:x:q"}, abRows(t, env.N2Pool, table))
	require.Equal(t, []string{"1:a:b", "2:y:q"}, abRows(t, env.N3Pool, table))
	require.Equal(t, []any{map[string]any{"id": "1", "a": "a", "b": "b"}}, changes[env.ServiceN1]["updated_rows"])
	require.Len(t, changes[env.ServiceN1]["failed_rows"], 1)
}
