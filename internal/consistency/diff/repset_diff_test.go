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
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pgedge/ace/pkg/taskstore"
)

// ---------------------------------------------------------------------------
// Validate
// ---------------------------------------------------------------------------

func TestRepsetDiffCmd_Validate(t *testing.T) {
	cluster := newTableSetCommand(taskstore.TaskTypeRepsetDiff)
	cluster.ClusterName, cluster.Nodes = "test_cluster", "all"
	tests := []struct {
		name        string
		cmd         RepsetDiffCmd
		wantErr     bool
		errContains string
	}{
		{
			name:        "missing cluster name",
			cmd:         RepsetDiffCmd{RepsetName: "default"},
			wantErr:     true,
			errContains: "cluster name is required",
		},
		{
			name:        "missing repset name",
			cmd:         RepsetDiffCmd{TableSetCommand: cluster},
			wantErr:     true,
			errContains: "repset name is required",
		},
		{
			name: "valid",
			cmd:  RepsetDiffCmd{TableSetCommand: cluster, RepsetName: "default"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.cmd.Validate()
			if tc.wantErr {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				if tc.errContains != "" && !strings.Contains(err.Error(), tc.errContains) {
					t.Errorf("error = %q, want it to contain %q", err.Error(), tc.errContains)
				}
			} else if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// parseSkipList
// ---------------------------------------------------------------------------

func TestRepsetDiffCmd_ParseSkipList_Empty(t *testing.T) {
	cmd := &RepsetDiffCmd{}
	if err := cmd.parseSkipList(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(cmd.skipTablesList) != 0 {
		t.Errorf("skipTablesList = %v, want empty", cmd.skipTablesList)
	}
}

func TestRepsetDiffCmd_ParseSkipList_FromFlag(t *testing.T) {
	cmd := NewRepsetDiffTask()
	cmd.SkipTables = "orders,audit_log,sessions"
	if err := cmd.parseSkipList(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	assertStringSlice(t, cmd.skipTablesList, []string{"orders", "audit_log", "sessions"})
}

func TestRepsetDiffCmd_ParseSkipList_FromFile(t *testing.T) {
	path := writeRepsetSkipFile(t, "orders", "audit_log")
	cmd := NewRepsetDiffTask()
	cmd.SkipFile = path
	if err := cmd.parseSkipList(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	assertStringSlice(t, cmd.skipTablesList, []string{"orders", "audit_log"})
}

func TestRepsetDiffCmd_ParseSkipList_FromBoth(t *testing.T) {
	path := writeRepsetSkipFile(t, "from_file")
	cmd := NewRepsetDiffTask()
	cmd.SkipTables = "from_flag"
	cmd.SkipFile = path
	if err := cmd.parseSkipList(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	assertStringSlice(t, cmd.skipTablesList, []string{"from_flag", "from_file"})
}

func TestRepsetDiffCmd_ParseSkipList_MissingFile(t *testing.T) {
	cmd := NewRepsetDiffTask()
	cmd.SkipFile = filepath.Join(t.TempDir(), "does-not-exist.txt")
	if err := cmd.parseSkipList(); err == nil {
		t.Fatal("expected error for missing skip file, got nil")
	}
}

// TestRepsetDiffCmd_ParseSkipList_SchemaQualified verifies that schema-qualified
// names pass through unchanged. Unlike SchemaDiffCmd, repset's parseSkipList
// does NOT strip the schema prefix.
func TestRepsetDiffCmd_ParseSkipList_SchemaQualified(t *testing.T) {
	cmd := NewRepsetDiffTask()
	cmd.SkipTables = "public.orders,myschema.audit_log"
	if err := cmd.parseSkipList(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	assertStringSlice(t, cmd.skipTablesList, []string{"public.orders", "myschema.audit_log"})
}

// ---------------------------------------------------------------------------
// NewRepsetDiffTask / CloneForSchedule
// ---------------------------------------------------------------------------

func TestRepsetDiffCmd_NewTask(t *testing.T) {
	task := NewRepsetDiffTask()
	if task.TaskID == "" {
		t.Error("TaskID should not be empty")
	}
	if task.TaskType != "REPSET_DIFF" {
		t.Errorf("TaskType = %q, want %q", task.TaskType, "REPSET_DIFF")
	}
	if task.TaskStatus != "PENDING" {
		t.Errorf("TaskStatus = %q, want %q", task.TaskStatus, "PENDING")
	}
	if task.Ctx == nil {
		t.Error("Ctx should not be nil")
	}
}

func TestRepsetDiffCmd_CloneForSchedule(t *testing.T) {
	original := NewRepsetDiffTask()
	original.ClusterName = "prod"
	original.DBName = "mydb"
	original.RepsetName = "default"
	original.Nodes = "n1,n2"
	original.SkipTables = "foo,bar"
	original.SkipFile = "/tmp/skip.txt"
	original.QuietMode = true
	original.BlockSize = 5000
	original.ConcurrencyFactor = 0.75
	original.CompareUnitSize = 50
	original.Output = "json"
	original.TableFilter = "id > 10"
	original.OverrideBlockSize = true
	original.Slicer = "sample"
	original.StoreOptions = taskstore.StoreOptions{SkipDBUpdate: true, TaskStorePath: "/tmp/store.db"}

	clone := original.CloneForSchedule(original.Ctx)

	if clone.Slicer != original.Slicer {
		t.Errorf("Slicer = %q, want %q", clone.Slicer, original.Slicer)
	}

	// All config fields should be copied.
	if clone.ClusterName != original.ClusterName {
		t.Errorf("ClusterName = %q, want %q", clone.ClusterName, original.ClusterName)
	}
	if clone.DBName != original.DBName {
		t.Errorf("DBName = %q, want %q", clone.DBName, original.DBName)
	}
	if clone.RepsetName != original.RepsetName {
		t.Errorf("RepsetName = %q, want %q", clone.RepsetName, original.RepsetName)
	}
	if clone.Nodes != original.Nodes {
		t.Errorf("Nodes = %q, want %q", clone.Nodes, original.Nodes)
	}
	if clone.SkipTables != original.SkipTables {
		t.Errorf("SkipTables = %q, want %q", clone.SkipTables, original.SkipTables)
	}
	if clone.SkipFile != original.SkipFile {
		t.Errorf("SkipFile = %q, want %q", clone.SkipFile, original.SkipFile)
	}
	if clone.QuietMode != original.QuietMode {
		t.Errorf("QuietMode = %v, want %v", clone.QuietMode, original.QuietMode)
	}
	if clone.BlockSize != original.BlockSize {
		t.Errorf("BlockSize = %d, want %d", clone.BlockSize, original.BlockSize)
	}
	if clone.ConcurrencyFactor != original.ConcurrencyFactor {
		t.Errorf("ConcurrencyFactor = %f, want %f", clone.ConcurrencyFactor, original.ConcurrencyFactor)
	}
	if clone.CompareUnitSize != original.CompareUnitSize {
		t.Errorf("CompareUnitSize = %d, want %d", clone.CompareUnitSize, original.CompareUnitSize)
	}
	if clone.Output != original.Output {
		t.Errorf("Output = %q, want %q", clone.Output, original.Output)
	}
	if clone.TableFilter != original.TableFilter {
		t.Errorf("TableFilter = %q, want %q", clone.TableFilter, original.TableFilter)
	}
	if clone.OverrideBlockSize != original.OverrideBlockSize {
		t.Errorf("OverrideBlockSize = %v, want %v", clone.OverrideBlockSize, original.OverrideBlockSize)
	}
	if clone.SkipDBUpdate != original.SkipDBUpdate {
		t.Errorf("SkipDBUpdate = %v, want %v", clone.SkipDBUpdate, original.SkipDBUpdate)
	}
	if clone.TaskStorePath != original.TaskStorePath {
		t.Errorf("TaskStorePath = %q, want %q", clone.TaskStorePath, original.TaskStorePath)
	}
	// Clone gets a fresh TaskID.
	if clone.TaskID == original.TaskID {
		t.Error("clone should have a new TaskID")
	}
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

func writeRepsetSkipFile(t *testing.T, lines ...string) string {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "skip-*.txt")
	if err != nil {
		t.Fatalf("create temp skip file: %v", err)
	}
	for _, line := range lines {
		if _, err := f.WriteString(line + "\n"); err != nil {
			t.Fatalf("write skip file: %v", err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close skip file: %v", err)
	}
	return f.Name()
}

func assertStringSlice(t *testing.T, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %v (len=%d), want %v (len=%d)", got, len(got), want, len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("[%d] = %q, want %q", i, got[i], want[i])
		}
	}
}
