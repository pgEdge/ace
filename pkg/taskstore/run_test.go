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

package taskstore

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/pgedge/ace/pkg/types"
	"github.com/stretchr/testify/require"
)

func newTask() *types.Task {
	return &types.Task{TaskID: "id", TaskType: TaskTypeTableDiff, TaskStatus: StatusPending, ClusterName: "c"}
}

// readTask reads the record of the task "id" from the database path.
func readTask(t *testing.T, path string) Record {
	t.Helper()
	store, err := New(path)
	require.NoError(t, err)
	defer store.Close()
	rec, err := store.Get("id")
	require.NoError(t, err)
	return rec
}

func TestRunTaskRecordsTheRun(t *testing.T) {
	errRun := errors.New("no such node")
	for _, tc := range []struct {
		name    string
		end     Record
		err     error
		status  string
		context map[string]any
	}{
		{name: "success", end: Record{TaskContext: map[string]any{"rows": "7"}},
			status: StatusCompleted, context: map[string]any{"rows": "7"}},
		{name: "failure", end: Record{TaskContext: map[string]any{"rows": "7"}}, err: errRun,
			status: StatusFailed, context: map[string]any{"rows": "7", "error": "no such node"}},
		{name: "failure without a context", err: errRun,
			status: StatusFailed, context: map[string]any{"error": "no such node"}},
		{name: "an error that is a result", end: Record{Status: StatusCompleted, TaskContext: map[string]any{"rows": "7"}}, err: errRun,
			status: StatusCompleted, context: map[string]any{"rows": "7"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "tasks.db")
			task := newTask()
			opts := &StoreOptions{TaskStorePath: path}
			start := Record{SchemaName: "s", TableName: "t", RepsetName: "r", DiffFilePath: "in",
				TaskContext: map[string]any{"mode": "diff"}}
			tc.end.DiffFilePath = "out"

			err := RunTask("test", task, opts, start, func() (Record, error) {
				require.Equal(t, StatusRunning, task.TaskStatus)
				rec, err := opts.TaskStore.Get("id")
				require.NoError(t, err)
				require.Equal(t, StatusRunning, rec.Status)
				require.Equal(t, "in", rec.DiffFilePath)
				require.Equal(t, map[string]any{"mode": "diff"}, rec.TaskContext)
				return tc.end, tc.err
			})

			require.Equal(t, tc.err, err)
			require.Equal(t, tc.status, task.TaskStatus)
			require.Nil(t, opts.TaskStore, "the store that the run opened is closed")

			rec := readTask(t, path)
			require.Equal(t, TaskTypeTableDiff, rec.TaskType)
			require.Equal(t, "c", rec.ClusterName)
			require.Equal(t, []string{"s", "t", "r"}, []string{rec.SchemaName, rec.TableName, rec.RepsetName})
			require.Equal(t, tc.status, rec.Status)
			require.Equal(t, "out", rec.DiffFilePath)
			require.Equal(t, tc.context, rec.TaskContext)
			require.True(t, rec.StartedAt.Equal(task.StartedAt))
			require.True(t, rec.FinishedAt.Equal(task.FinishedAt))
			require.Equal(t, task.TimeTaken, rec.TimeTaken)
		})
	}
}

// A store of the caller stays open and set, so that other tasks can use it.
func TestRunTaskKeepsTheStoreOfTheCaller(t *testing.T) {
	store, err := New(filepath.Join(t.TempDir(), "tasks.db"))
	require.NoError(t, err)
	defer store.Close()

	opts := &StoreOptions{TaskStore: store}
	require.NoError(t, RunTask("test", newTask(), opts, Record{}, func() (Record, error) { return Record{}, nil }))
	require.Same(t, store, opts.TaskStore)
	rec, err := store.Get("id")
	require.NoError(t, err)
	require.Equal(t, StatusCompleted, rec.Status)
}

// A task without a record still gets its status and its times.
func TestRunTaskWithoutRecord(t *testing.T) {
	dir := t.TempDir()
	for name, opts := range map[string]*StoreOptions{
		"turned off": {SkipDBUpdate: true, TaskStorePath: filepath.Join(dir, "tasks.db")},
		// A directory is not a database.
		"store does not open": {TaskStorePath: dir},
	} {
		t.Run(name, func(t *testing.T) {
			task := newTask()
			task.TaskID = ""
			err := RunTask("test", task, opts, Record{}, func() (Record, error) {
				require.Nil(t, opts.TaskStore)
				return Record{}, nil
			})
			require.NoError(t, err)
			require.NotEmpty(t, task.TaskID)
			require.Equal(t, StatusCompleted, task.TaskStatus)
			require.False(t, task.FinishedAt.Before(task.StartedAt))
			require.NoFileExists(t, filepath.Join(dir, "tasks.db"))
		})
	}
}

// A run that panics is not a success. Its record keeps the diff file and the
// context of the start.
func TestRunTaskRecordsAPanicAsAFailure(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tasks.db")
	task := newTask()
	start := Record{DiffFilePath: "in", TaskContext: map[string]any{"mode": "diff"}}
	require.PanicsWithValue(t, "boom", func() {
		_ = RunTask("test", task, &StoreOptions{TaskStorePath: path}, start, func() (Record, error) { panic("boom") })
	})
	require.Equal(t, StatusFailed, task.TaskStatus)
	rec := readTask(t, path)
	require.Equal(t, StatusFailed, rec.Status)
	require.Equal(t, "in", rec.DiffFilePath)
	require.Equal(t, map[string]any{"mode": "diff", "error": errNoResult.Error()}, rec.TaskContext)
	require.NotContains(t, start.TaskContext, "error")
}
