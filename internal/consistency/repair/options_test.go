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
	"reflect"
	"testing"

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
