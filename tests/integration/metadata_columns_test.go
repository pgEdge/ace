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
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/pgedge/ace/internal/consistency/repair"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/stretchr/testify/require"
)

// TestColumnsNamedAsMetadata checks a table that has columns with the names
// of the row metadata, commit_ts and node_origin: the diff result keeps the
// values of the columns and the metadata of the row, and table-repair writes
// the columns and uses the metadata.
func TestColumnsNamedAsMetadata(t *testing.T) {
	const (
		defs = "id int PRIMARY KEY, commit_ts timestamptz, node_origin text, note text"
		cols = "id, commit_ts, node_origin, note"
	)
	ctx := context.Background()
	env := newSpockEnv()
	nodes := []string{env.ServiceN1, env.ServiceN2}
	n1Rows := []string{"(1, '2020-01-01 00:00:00+00', 'site-7', 'x')", "(2, '2021-01-01 00:00:00+00', 'site-8', 'y')"}
	n2Rows := []string{"(1, '2019-01-01 00:00:00+00', 'site-1', 'x')"}

	tableDiff := func(t *testing.T, table string) string { return env.runTableDiff(t, table, nodes) }
	rerun := func(t *testing.T, table string) string {
		task := env.newTableDiffTask(t, table, nodes)
		require.NoError(t, task.RunChecks(false))
		task.DiffFilePath = env.runTableDiff(t, table, nodes)
		require.NoError(t, task.ExecuteRerunTask())
		return task.DiffFilePath
	}
	mtreeDiff := func(t *testing.T, table string) string {
		m := env.newMerkleTreeTask(t, table, nodes)
		require.NoError(t, m.RunChecks(false))
		require.NoError(t, m.MtreeInit())
		t.Cleanup(func() { require.NoError(t, m.MtreeTeardown()) })
		require.NoError(t, m.BuildMtree())
		d := env.newMerkleTreeTask(t, table, nodes)
		d.Mode = "diff"
		require.NoError(t, d.RunChecks(false))
		require.NoError(t, d.DiffMtree())
		return d.DiffFilePath
	}
	sourceOfTruth := func(task *repair.TableRepairTask) { task.SourceOfTruth = env.ServiceN1 }
	plan := func(action string) func(task *repair.TableRepairTask) {
		return func(task *repair.TableRepairTask) {
			path := filepath.Join(t.TempDir(), "plan.yaml")
			require.NoError(t, os.WriteFile(path, []byte(fmt.Sprintf(
				"version: 1\ntables:\n  %s:\n    default_action: %s\n", task.QualifiedTableName, action)), 0o600))
			task.RepairPlanPath = path
		}
	}

	for i, tc := range []struct {
		name           string
		n1Rows, n2Rows []string
		diff           func(t *testing.T, table string) string
		repair         func(task *repair.TableRepairTask)
	}{
		{"SourceOfTruth", n1Rows, n2Rows, tableDiff, sourceOfTruth},
		{"Rerun", n1Rows, n2Rows, rerun, sourceOfTruth},
		{"Mtree", n1Rows, n2Rows, mtreeDiff, sourceOfTruth},
		{"PreserveOrigin", n1Rows, n2Rows, tableDiff, func(task *repair.TableRepairTask) {
			sourceOfTruth(task)
			task.PreserveOrigin = true
		}},
		{"FixNulls", n1Rows[:1], []string{"(1, NULL, NULL, 'x')"}, tableDiff,
			func(task *repair.TableRepairTask) { task.FixNulls = true }},
		{"Bidirectional", n1Rows[1:], n2Rows, tableDiff,
			func(task *repair.TableRepairTask) { task.Bidirectional, task.InsertOnly = true, true }},
		// The stale check compares the commit timestamps of the rows. The
		// column has older values, which would make each row stale.
		{"PlanStaleCheck", n1Rows, n2Rows, tableDiff, plan("{type: keep_n1, allow_stale_repairs: false}")},
		// In a plan, the column comes before the metadata: n1 has the
		// newer value of the column, although n2 wrote its row later.
		{"PlanColumnFirst", n1Rows, n2Rows, tableDiff,
			plan("{type: custom, helpers: {pick_freshest: {key: commit_ts, tie: n2}}}")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Now().Add(-time.Hour)
			table := typedKeyTable(t, env, fmt.Sprintf("ace_meta_cols_%d", i), defs, cols, tc.n1Rows, tc.n2Rows)
			want := tableRows(t, ctx, env.N1Pool, table)
			if tc.name == "Bidirectional" {
				want = append(tableRows(t, ctx, env.N2Pool, table), want...)
			}

			path := tc.diff(t, table)
			for _, row := range readDiffReport(t, path).NodeDiffs[env.pairKey()].Rows[env.ServiceN1] {
				origin, ok := row.Get("node_origin")
				require.True(t, ok, "the row must have the column node_origin")
				require.Contains(t, []any{"site-7", "site-8"}, origin)
				_, ok = row.Get("commit_ts")
				require.True(t, ok, "the row must have the column commit_ts")

				raw, _ := row.Get(utils.RowMetadataKey)
				meta, ok := raw.(map[string]any)
				require.True(t, ok)
				require.Equal(t, "local", meta["node_origin"])
				ts, err := time.Parse(time.RFC3339Nano, fmt.Sprint(meta["commit_ts"]))
				require.NoError(t, err)
				require.True(t, ts.After(start), "commit_ts of the metadata is %s", ts)
			}

			task := env.newTableRepairTask("", table, path)
			tc.repair(task)
			require.NoError(t, task.Run(false))
			require.Equal(t, want, tableRows(t, ctx, env.N1Pool, table))
			require.Equal(t, want, tableRows(t, ctx, env.N2Pool, table))
			env.assertNoTableDiff(t, table)

			var origins int
			require.NoError(t, env.N2Pool.QueryRow(ctx,
				"SELECT count(*) FROM pg_replication_origin WHERE roname LIKE '%site-%'").Scan(&origins))
			require.Zero(t, origins, "a value of the column must not become a replication origin")
		})
	}

	t.Run("KeyColumn", func(t *testing.T) {
		table := typedKeyTable(t, env, "ace_meta_cols_key",
			"commit_ts timestamptz, node_origin text, note text, PRIMARY KEY (commit_ts, node_origin)",
			"commit_ts, node_origin, note",
			[]string{"('2020-01-01 00:00:00+00', 'a', 'x')", "('2020-01-01 00:00:00+00', 'b', 'x')"},
			[]string{"('2020-01-01 00:00:00+00', 'a', 'y')"})
		want := tableRows(t, ctx, env.N1Pool, table)
		task := env.newTableRepairTask(env.ServiceN1, table, tableDiff(t, table))
		require.NoError(t, task.Run(false))
		require.Equal(t, want, tableRows(t, ctx, env.N2Pool, table))
	})

	t.Run("RowWithoutColumn", func(t *testing.T) {
		table := typedKeyTable(t, env, "ace_meta_cols_lost", defs, cols, n1Rows, n2Rows)
		before := tableRows(t, ctx, env.N2Pool, table)
		path := copyDiffResult(t, tableDiff(t, table), func(m map[string]any) {
			m["columns"] = append(m["columns"].([]any), map[string]any{"name": "lost", "type": "text"})
		})
		task := env.newTableRepairTask(env.ServiceN1, table, path)
		require.ErrorContains(t, task.Run(false), "no value for the column lost, run the diff again")
		require.Equal(t, before, tableRows(t, ctx, env.N2Pool, table), "a refused repair must not write")
	})
}
