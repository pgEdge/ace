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
	"os"
	"path/filepath"
	"testing"

	"github.com/pgedge/ace/internal/consistency/diff"
	"github.com/pgedge/ace/pkg/types"
	"github.com/stretchr/testify/require"
)

// testCommitTimestampsOff runs the diff commands and table-repair on native-n1,
// where track_commit_timestamp is on, and native-n4, where it is off.
func testCommitTimestampsOff(t *testing.T, state *nativeClusterState) {
	const (
		clusterName = "native_commit_ts_off"
		table       = "public.commit_ts_off"
	)
	ctx := context.Background()
	writeNativeClusterConfig(t, clusterName, []types.NodeGroup{
		{Name: nativeServiceN1, IsActive: "yes", PublicIP: state.n1Host, Port: state.n1Port},
		{Name: nativeServiceN4, IsActive: "yes", PublicIP: state.n4Host, Port: state.n4Port},
	})
	env := newNativeEnv(state)
	env.N2Pool, env.N2Host, env.N2Port = state.n4Pool, state.n4Host, state.n4Port
	env.ServiceN2 = nativeServiceN4
	env.ClusterName = clusterName
	env.ClusterNodes[1]["Name"] = nativeServiceN4
	env.ClusterNodes[1]["PublicIP"] = state.n4Host
	env.ClusterNodes[1]["Port"] = state.n4Port
	nodes := []string{nativeServiceN1, nativeServiceN4}

	t.Cleanup(func() {
		for _, pool := range env.pools() {
			execOK(t, context.Background(), pool, "DROP TABLE IF EXISTS "+table) // nosemgrep
		}
		removeFile(t, clusterName+".json")
	})
	for _, pool := range env.pools() {
		execOK(t, ctx, pool, "CREATE TABLE "+table+" (id int PRIMARY KEY, v text)")                     // nosemgrep
		execOK(t, ctx, pool, "INSERT INTO "+table+" SELECT i, 'v' || i FROM generate_series(1, 100) i") // nosemgrep
	}

	newDiff := func(t *testing.T) *diff.TableDiffTask {
		t.Helper()
		task := env.newTableDiffTask(t, table, nodes)
		require.NoError(t, task.RunChecks(false))
		return task
	}

	until := newDiff(t)
	until.Until = "2100-01-01T00:00:00Z"
	origin := newDiff(t)
	origin.AgainstOrigin = "1"
	require.ErrorContains(t, until.ExecuteTask(), "--until cannot be used", "the tables match, and the option is still refused")
	require.ErrorContains(t, origin.ExecuteTask(), "--against-origin cannot be used")

	// One changed row and one row on native-n1 only.
	execOK(t, ctx, env.N1Pool, "UPDATE "+table+" SET v = 'changed' WHERE id = 1") // nosemgrep
	execOK(t, ctx, env.N2Pool, "DELETE FROM "+table+" WHERE id = 2")              // nosemgrep

	// checkDiff checks the two differences and that no row has a timestamp
	// or an origin, also not the rows of the node that has them.
	checkDiff := func(t *testing.T, path string) {
		t.Helper()
		require.NotEmpty(t, path)
		out := readDiffReport(t, path)
		require.NotNil(t, out.Summary.CommitTSTracked)
		require.False(t, *out.Summary.CommitTSTracked)
		require.Len(t, out.NodeDiffs, 1)
		for _, pair := range out.NodeDiffs {
			require.Len(t, pair.Rows[nativeServiceN1], 2)
			require.Len(t, pair.Rows[nativeServiceN4], 1)
			for _, rows := range pair.Rows {
				for _, row := range rows {
					raw, ok := row.Get("_spock_metadata_")
					require.True(t, ok)
					meta, err := json.Marshal(raw)
					require.NoError(t, err)
					require.JSONEq(t, `{"commit_ts": null, "node_origin": null}`, string(meta))
				}
			}
		}
	}

	var diffDir string
	t.Run("TableDiff", func(t *testing.T) {
		task := newDiff(t)
		out := captureLog(t, func() { require.NoError(t, task.ExecuteTask()) })
		require.Contains(t, out, "track_commit_timestamp is off on node(s) "+nativeServiceN4+":")
		diffDir = task.DiffFilePath
		checkDiff(t, diffDir)
	})
	require.NotEmpty(t, diffDir)

	t.Run("MtreeDiff", func(t *testing.T) {
		m := env.newMerkleTreeTask(t, table, nodes)
		require.NoError(t, m.RunChecks(false))
		require.NoError(t, m.MtreeInit())
		t.Cleanup(func() { require.NoError(t, m.MtreeTeardown()) })
		require.NoError(t, m.BuildMtree())

		until := env.newMerkleTreeTask(t, table, nodes)
		until.Mode = "diff"
		until.Until = "2100-01-01T00:00:00Z"
		require.NoError(t, until.RunChecks(false))
		require.ErrorContains(t, until.DiffMtree(), "--until cannot be used")

		d := env.newMerkleTreeTask(t, table, nodes)
		d.Mode = "diff"
		require.NoError(t, d.RunChecks(false))
		require.NoError(t, d.DiffMtree())
		checkDiff(t, d.DiffFilePath)
	})

	// tracked is the same result without the field, which counts as made with
	// the timestamps.
	tracked := copyDiffResult(t, diffDir, func(m map[string]any) {
		delete(m["summary"].(map[string]any), "commit_ts_tracked")
	})

	t.Run("Rerun", func(t *testing.T) {
		rerun := newDiff(t)
		rerun.DiffFilePath = tracked
		require.NoError(t, rerun.ExecuteRerunTask())
		// The new result has the flag of the rerun, not the one of the diff.
		checkDiff(t, rerun.DiffFilePath)

		rerun = newDiff(t)
		rerun.DiffFilePath = copyDiffResult(t, diffDir, func(m map[string]any) {
			m["summary"].(map[string]any)["until"] = "2100-01-01T00:00:00Z"
		})
		require.ErrorContains(t, rerun.ExecuteRerunTask(), "--until cannot be used")
	})

	t.Run("Repair", func(t *testing.T) {
		n1Rows, n4Rows := tableRows(t, ctx, env.N1Pool, table), tableRows(t, ctx, env.N2Pool, table)

		preserve := env.newTableRepairTask(nativeServiceN1, table, diffDir)
		preserve.PreserveOrigin = true
		require.ErrorContains(t, preserve.Run(false), "--preserve-origin needs")

		stale := filepath.Join(t.TempDir(), "plan.yaml")
		require.NoError(t, os.WriteFile(stale, []byte(`
version: 1
tables:
  `+table+`:
    default_action: {type: keep_n1, allow_stale_repairs: false}
`), 0o600))
		for _, c := range []struct{ result, want string }{
			{diffDir, "track_commit_timestamp was off"},
			{tracked, "track_commit_timestamp is off on node(s) " + nativeServiceN4},
		} {
			task := env.newTableRepairTask("", table, c.result)
			task.RepairPlanPath = stale
			require.ErrorContains(t, task.Run(false), c.want)
		}
		require.Equal(t, n1Rows, tableRows(t, ctx, env.N1Pool, table), "a refused repair must not write")
		require.Equal(t, n4Rows, tableRows(t, ctx, env.N2Pool, table), "a refused repair must not write")

		plain := env.newTableRepairTask(nativeServiceN1, table, diffDir)
		require.NoError(t, plain.Run(false))
		env.assertNoTableDiff(t, table)
	})
}
