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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/internal/consistency/diff"
	"github.com/pgedge/ace/internal/consistency/mtree"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/types"
	"github.com/stretchr/testify/require"
)

// typedKeyTable creates a table with the given column definitions on both
// nodes, adds it to the default replication set, and loads rows on each node
// in repair mode, so that nothing is replicated. It returns the qualified
// table name.
func typedKeyTable(t *testing.T, env *testEnv, name, defs, cols string, n1Rows, n2Rows []string) string {
	t.Helper()
	ctx := context.Background()
	qualifiedTable := fmt.Sprintf("%s.%s", testSchema, name)
	for _, pool := range env.pools() {
		_, err := pool.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (%s)", qualifiedTable, defs)) // nosemgrep
		require.NoError(t, err)
		if env.HasSpock {
			_, err = pool.Exec(ctx, "SELECT spock.repset_add_table('default', $1)", qualifiedTable)
			require.NoError(t, err)
		}
	}
	t.Cleanup(func() {
		for _, pool := range env.pools() {
			if env.HasSpock {
				repsetRemoveTable(t, context.Background(), pool, "default", qualifiedTable)
			}
			execOK(t, context.Background(), pool, "DROP TABLE IF EXISTS "+qualifiedTable+" CASCADE") // nosemgrep
		}
	})
	for _, side := range []struct {
		pool *pgxpool.Pool
		rows []string
	}{{env.N1Pool, n1Rows}, {env.N2Pool, n2Rows}} {
		if len(side.rows) == 0 {
			continue
		}
		tx, err := side.pool.Begin(ctx)
		require.NoError(t, err)
		env.withRepairModeTx(t, ctx, tx, func() {
			_, err := tx.Exec(ctx, fmt.Sprintf("INSERT INTO %s (%s) VALUES %s", qualifiedTable, cols, strings.Join(side.rows, ", "))) // nosemgrep
			require.NoError(t, err)
		})
		require.NoError(t, tx.Commit(ctx))
	}
	return qualifiedTable
}

// diffResultOf reads the result of the last run of a table-diff or mtree
// table-diff task, as the JSON report has it. A run that found no
// differences has no result; then the result has no pairs.
func diffResultOf(t *testing.T, task any) types.DiffOutput {
	t.Helper()
	var path string
	var summary types.DiffSummary
	switch tk := task.(type) {
	case *diff.TableDiffTask:
		path, summary = tk.DiffFilePath, tk.DiffResult.Summary
	case *mtree.MerkleTreeTask:
		path, summary = tk.DiffFilePath, tk.DiffResult.Summary
	default:
		t.Fatalf("diffResultOf: unsupported task %T", task)
	}
	if path == "" {
		require.Zero(t, summary.DiffPairs(), "the run counted differences but wrote no result")
		return types.DiffOutput{NodeDiffs: map[string]types.DiffByNodePair{}, Summary: summary}
	}
	return readDiffReport(t, path)
}

// intValue returns a whole number from a value of a diff row: the text of
// an integer, as a diff writes it, a Go integer or a JSON number.
func intValue(v any) (int64, bool) {
	switch x := v.(type) {
	case string:
		n, err := strconv.ParseInt(x, 10, 64)
		return n, err == nil
	case int32:
		return int64(x), true
	case int64:
		return x, true
	case int:
		return int64(x), true
	case json.Number:
		n, err := x.Int64()
		return n, err == nil
	case float64:
		if x == float64(int64(x)) {
			return int64(x), true
		}
	}
	return 0, false
}

// diffPairs returns the differing rows of the last run of a task, by node
// pair, as the JSON report has them.
func diffPairs(t *testing.T, task any) map[string]types.DiffByNodePair {
	t.Helper()
	return diffResultOf(t, task).NodeDiffs
}

// readDiffReport reads the diff result at path as the JSON report has it.
func readDiffReport(t *testing.T, path string) types.DiffOutput {
	t.Helper()
	var out types.DiffOutput
	require.NoError(t, json.Unmarshal(diffReportData(t, path), &out))
	return out
}

// diffReportData builds the JSON report of the diff result at path, the
// result directory or the JSON report next to it, and returns its text.
// The report is built from the directory, as diff-report builds it, so a
// run that wrote no report can be read too.
func diffReportData(t *testing.T, path string) []byte {
	t.Helper()
	r, err := utils.OpenDiffResult(path)
	require.NoError(t, err)
	jsonPath, err := utils.WriteJSONDiffReport(context.Background(), r)
	require.NoError(t, err)
	data, err := os.ReadFile(jsonPath)
	require.NoError(t, err)
	return data
}

// copyDiffResult copies the result directory of diffFile into a new
// directory, applies edit to the manifest of the copy, and returns the path
// of the copy.
func copyDiffResult(t *testing.T, diffFile string, edit func(manifest map[string]any)) string {
	t.Helper()
	r, err := utils.OpenDiffResult(diffFile)
	require.NoError(t, err)
	dstDir := filepath.Join(t.TempDir(), filepath.Base(r.Dir))
	require.NoError(t, os.CopyFS(dstDir, os.DirFS(r.Dir)))

	path := filepath.Join(dstDir, "manifest.json")
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	// UseNumber keeps large integers such as max_diff_rows exact.
	var manifest map[string]any
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	require.NoError(t, dec.Decode(&manifest))
	edit(manifest)
	data, err = json.Marshal(manifest)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, data, 0o600))
	return dstDir
}

// TestDiffReportFormatVersionChecked checks that table-diff writes the
// format version, and that repair and rerun refuse a result written in
// another row format: by a newer ACE, or by an older one.
func TestDiffReportFormatVersionChecked(t *testing.T) {
	env := newSpockEnv()
	qualifiedTable := typedKeyTable(t, env, "ace_format_version", "id int PRIMARY KEY, v text", "id, v",
		[]string{"(1, 'a')"}, []string{"(1, 'b')"})
	nodes := []string{env.ServiceN1, env.ServiceN2}
	diffFile := env.runTableDiff(t, qualifiedTable, nodes)
	require.Equal(t, types.DiffFormatVersion, readDiffReport(t, diffFile).FormatVersion)

	// Versions 0 and 1 held Go values without the trailing zeros of a
	// numeric, version 2 Go values: their keys do not match the rows read
	// now, so the diff must run again.
	for _, tc := range []struct {
		version int
		want    string
	}{
		{types.DiffFormatVersion + 1, "unsupported diff report format version"},
		{2, "run the diff again"},
		{1, "run the diff again"},
		{0, "run the diff again"},
	} {
		result := copyDiffResult(t, diffFile, func(m map[string]any) {
			m["row_format_version"] = tc.version
		})
		err := env.newTableRepairTask(env.ServiceN1, qualifiedTable, result).ValidateAndPrepare()
		require.ErrorContains(t, err, tc.want, "repair of version %d", tc.version)

		rerunTask := env.newTableDiffTask(t, qualifiedTable, nodes)
		rerunTask.DiffFilePath = result
		err = rerunTask.ExecuteRerunTask()
		require.ErrorContains(t, err, tc.want, "rerun of version %d", tc.version)
	}
}

// TestDiffReportOnRequest checks that a diff run without an output option
// writes only the result directory, that table-rerun reads such a result,
// and that a run with --output json writes the JSON report with the content
// that diff-report builds from the directory.
func TestDiffReportOnRequest(t *testing.T) {
	env := newSpockEnv()
	qualifiedTable := typedKeyTable(t, env, "ace_report_on_request", "id int PRIMARY KEY, v text", "id, v",
		[]string{"(1, 'a')", "(2, 'a')"}, []string{"(1, 'b')"})
	nodes := []string{env.ServiceN1, env.ServiceN2}
	require.NoError(t, removeTestDiffResults())
	t.Cleanup(func() { require.NoError(t, removeTestDiffResults()) })

	task := env.newTableDiffTask(t, qualifiedTable, nodes)
	require.NoError(t, task.RunChecks(false))
	require.NoError(t, task.ExecuteTask())
	dir := task.DiffFilePath
	require.DirExists(t, dir)
	require.Equal(t, dir, task.DiffResultDir)
	require.NoFileExists(t, dir+".json")
	require.NoFileExists(t, dir+".html")

	rerun := env.newTableDiffTask(t, qualifiedTable, nodes)
	rerun.DiffFilePath = dir
	rerun.Output = "json"
	require.NoError(t, rerun.ExecuteRerunTask())
	require.NotEqual(t, dir, rerun.DiffFilePath, "the rerun writes a new result")
	require.DirExists(t, rerun.DiffFilePath)
	runReport, err := os.ReadFile(rerun.DiffFilePath + ".json")
	require.NoError(t, err)
	require.Equal(t, string(runReport), string(diffReportData(t, rerun.DiffFilePath)))

	withReport := env.newTableDiffTask(t, qualifiedTable, nodes)
	withReport.Output = "json"
	require.NoError(t, withReport.RunChecks(false))
	require.NoError(t, withReport.ExecuteTask())
	require.DirExists(t, withReport.DiffFilePath)
	runReport, err = os.ReadFile(withReport.DiffFilePath + ".json")
	require.NoError(t, err)
	require.Equal(t, string(runReport), string(diffReportData(t, withReport.DiffFilePath)))
	out := readDiffReport(t, withReport.DiffFilePath)
	require.Equal(t, 2, out.Summary.DiffRowsCount[env.ServiceN1+"/"+env.ServiceN2])
}
