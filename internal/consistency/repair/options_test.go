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

package repair

import (
	"path/filepath"
	"reflect"
	"testing"

	"github.com/pgedge/ace/pkg/taskstore"
	"github.com/stretchr/testify/require"
)

// The repair report has the value of every option.
func TestReportHasAllOptions(t *testing.T) {
	names := map[string]string{"diff_file": "diff_file_path", "repair_plan": "repair_plan_path"}
	options := reflect.TypeFor[RepairOptions]()
	for i := range options.NumField() {
		name := options.Field(i).Tag.Get("json")
		if other, ok := names[name]; ok {
			name = other
		}
		task := NewTableRepairTask()
		var want any
		switch f := reflect.ValueOf(&task.RepairOptions).Elem().Field(i); f.Kind() {
		case reflect.Bool:
			f.SetBool(true)
			want = true
		case reflect.String:
			f.SetString("x")
			want = "x"
		default:
			t.Fatalf("the test cannot set %s", name)
		}
		require.Equal(t, want, task.initialiseReport().SuppliedArgs[name], name)
	}
}

// The record of a task has the options also after the repair ends, with and
// without an error.
func TestRecordKeepsOptions(t *testing.T) {
	t.Chdir(t.TempDir())
	store, err := taskstore.New(filepath.Join(t.TempDir(), "tasks.db"))
	require.NoError(t, err)
	defer store.Close()

	for name, tc := range map[string]struct {
		options RepairOptions
		status  string
	}{
		"success": {RepairOptions{FixNulls: true, PreserveOrigin: true, DryRun: true, GenerateReport: true}, taskstore.StatusCompleted},
		"error":   {RepairOptions{InsertOnly: true}, taskstore.StatusFailed},
	} {
		t.Run(name, func(t *testing.T) {
			task := NewTableRepairTask()
			task.ClusterName, task.QualifiedTableName = "c", "s.t"
			task.RepairOptions = tc.options
			task.diff = &diffInput{}
			task.TaskStore = store
			runErr := task.Run(true)

			rec, err := store.Get(task.TaskID)
			require.NoError(t, err)
			require.Equal(t, tc.status, rec.Status, "%v", runErr)
			for option, value := range task.args() {
				require.Equal(t, value, rec.TaskContext[option], option)
			}
			require.Equal(t, "s.t", rec.TaskContext["qualified_table"])
			require.Equal(t, tc.options.GenerateReport, rec.TaskContext["repair_report"] != nil)
		})
	}
}
