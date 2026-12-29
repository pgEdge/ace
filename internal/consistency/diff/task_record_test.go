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

package diff

import (
	"path/filepath"
	"testing"

	"github.com/pgedge/ace/pkg/taskstore"
	"github.com/stretchr/testify/require"
)

// The record of a rerun has its own type, also when the rerun fails before
// it reads a row.
func TestRerunRecordHasItsType(t *testing.T) {
	store, err := taskstore.New(filepath.Join(t.TempDir(), "tasks.db"))
	require.NoError(t, err)
	defer store.Close()

	task := NewTableDiffTask()
	task.ClusterName = "c"
	task.Mode = "rerun"
	task.DiffFilePath = filepath.Join(t.TempDir(), "missing")
	task.TaskStore = store
	runErr := task.ExecuteTask()
	require.Error(t, runErr)

	rec, err := store.Get(task.TaskID)
	require.NoError(t, err)
	require.Equal(t, taskstore.TaskTypeTableRerun, rec.TaskType)
	require.Equal(t, taskstore.StatusFailed, rec.Status)
	require.Equal(t, runErr.Error(), rec.TaskContext["error"])
}

// A schema without tables needs no connection to a node, so this checks only
// the record.
func TestSchemaDiffRecord(t *testing.T) {
	store, err := taskstore.New(filepath.Join(t.TempDir(), "tasks.db"))
	require.NoError(t, err)
	defer store.Close()

	task := NewSchemaDiffTask()
	task.ClusterName = "c"
	task.SchemaName = "s"
	task.Compare = CompareData
	task.TaskStore = store
	require.NoError(t, task.ExecuteTask())

	rec, err := store.Get(task.TaskID)
	require.NoError(t, err)
	require.Equal(t, taskstore.TaskTypeSchemaDiff, rec.TaskType)
	require.Equal(t, taskstore.StatusCompleted, rec.Status)
	require.Equal(t, "c", rec.ClusterName)
	require.Equal(t, "s", rec.SchemaName)
	require.Equal(t, CompareData, rec.TaskContext["compare"])
	require.Equal(t, false, rec.TaskContext["ddl_only"])
}

// The record of a command that compares many tables has the outcome of the
// tables.
func TestDiffSummaryTaskContext(t *testing.T) {
	var empty DiffSummary
	require.Equal(t, map[string]any{
		"tables_total": 4, "tables_diffed": 0, "tables_failed": 0, "tables_skipped": 0, "tables_missing": 0,
	}, empty.taskContext(4))

	s := DiffSummary{
		MatchedTables:  []string{"s.a"},
		DifferedTables: []string{"s.b", "s.c"},
		FailedTables:   []FailedTableInfo{{Table: "s.d"}},
		SkippedTables:  []string{"s.e", "s.f (no SELECT privilege on n1)"},
		MissingTables:  []MissingTableInfo{{Table: "s.g"}},
		ResultDirs:     []string{"s_b_diffs-1", "s_c_diffs-1"},
	}
	require.Equal(t, map[string]any{
		"tables_total": 6, "tables_diffed": 3, "tables_failed": 1, "tables_skipped": 2, "tables_missing": 1,
		"failed_tables":    []string{"s.d"},
		"diff_result_dirs": []string{"s_b_diffs-1", "s_c_diffs-1"},
	}, s.taskContext(6))
}
