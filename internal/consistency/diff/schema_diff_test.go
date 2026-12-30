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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/internal/consistency/schema"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/types"
)

// writeSkipFile is a helper that writes lines to a temp file and returns its path.
func writeSkipFile(t *testing.T, lines ...string) string {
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

// TestParseSkipList_Empty verifies that an empty SkipTables / SkipFile leaves
// skipTablesList empty (no allocations, no errors).
func TestParseSkipList_Empty(t *testing.T) {
	cmd := &SchemaDiffCmd{SchemaName: "public"}
	if err := cmd.parseSkipList(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(cmd.skipTablesList) != 0 {
		t.Errorf("skipTablesList = %v, want empty", cmd.skipTablesList)
	}
}

// TestParseSkipList_FromFlag verifies comma-separated tables in SkipTables are
// split into individual entries. Schema-qualified entries are stripped.
func TestParseSkipList_FromFlag(t *testing.T) {
	cmd := NewSchemaDiffTask()
	cmd.SchemaName = "public"
	cmd.SkipTables = "public.orders,public.audit_log,public.sessions"
	if err := cmd.parseSkipList(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []string{"orders", "audit_log", "sessions"}
	if len(cmd.skipTablesList) != len(want) {
		t.Fatalf("skipTablesList len = %d, want %d", len(cmd.skipTablesList), len(want))
	}
	for i, w := range want {
		if cmd.skipTablesList[i] != w {
			t.Errorf("skipTablesList[%d] = %q, want %q", i, cmd.skipTablesList[i], w)
		}
	}
}

// TestParseSkipList_FromFile verifies that tables listed one-per-line in a
// skip file are read and stored correctly, with schema prefix stripped.
func TestParseSkipList_FromFile(t *testing.T) {
	path := writeSkipFile(t, "public.orders", "public.audit_log")
	cmd := NewSchemaDiffTask()
	cmd.SchemaName = "public"
	cmd.SkipFile = path
	if err := cmd.parseSkipList(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []string{"orders", "audit_log"}
	if len(cmd.skipTablesList) != len(want) {
		t.Fatalf("skipTablesList len = %d, want %d", len(cmd.skipTablesList), len(want))
	}
	for i, w := range want {
		if cmd.skipTablesList[i] != w {
			t.Errorf("skipTablesList[%d] = %q, want %q", i, cmd.skipTablesList[i], w)
		}
	}
}

// TestParseSkipList_FromBoth verifies that entries from both SkipTables and
// SkipFile are merged, with the flag entries first.
func TestParseSkipList_FromBoth(t *testing.T) {
	path := writeSkipFile(t, "public.from_file")
	cmd := NewSchemaDiffTask()
	cmd.SchemaName = "public"
	cmd.SkipTables = "public.from_flag"
	cmd.SkipFile = path
	if err := cmd.parseSkipList(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []string{"from_flag", "from_file"}
	if len(cmd.skipTablesList) != len(want) {
		t.Fatalf("skipTablesList = %v, want %v", cmd.skipTablesList, want)
	}
	for i, w := range want {
		if cmd.skipTablesList[i] != w {
			t.Errorf("skipTablesList[%d] = %q, want %q", i, cmd.skipTablesList[i], w)
		}
	}
}

// TestParseSkipList_MissingFile verifies that a non-existent SkipFile path
// returns an error rather than silently succeeding.
func TestParseSkipList_MissingFile(t *testing.T) {
	cmd := NewSchemaDiffTask()
	cmd.SchemaName = "public"
	cmd.SkipFile = filepath.Join(t.TempDir(), "does-not-exist.txt")
	if err := cmd.parseSkipList(); err == nil {
		t.Fatal("expected error for missing skip file, got nil")
	}
}

// TestParseSkipList_SingleEntry verifies a single table name with no comma
// is stored as one entry (regression guard: Split("x", ",") -> ["x"]).
func TestParseSkipList_SingleEntry(t *testing.T) {
	cmd := NewSchemaDiffTask()
	cmd.SchemaName = "public"
	cmd.SkipTables = "public.orders"
	if err := cmd.parseSkipList(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(cmd.skipTablesList) != 1 {
		t.Fatalf("skipTablesList len = %d, want 1", len(cmd.skipTablesList))
	}
	if cmd.skipTablesList[0] != "orders" {
		t.Errorf("skipTablesList[0] = %q, want %q", cmd.skipTablesList[0], "orders")
	}
}

// TestParseSkipList_UnqualifiedNames verifies that bare table names (without
// schema prefix) pass through unchanged.
func TestParseSkipList_UnqualifiedNames(t *testing.T) {
	cmd := NewSchemaDiffTask()
	cmd.SchemaName = "public"
	cmd.SkipTables = "orders,audit_log"
	if err := cmd.parseSkipList(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []string{"orders", "audit_log"}
	if len(cmd.skipTablesList) != len(want) {
		t.Fatalf("skipTablesList len = %d, want %d", len(cmd.skipTablesList), len(want))
	}
	for i, w := range want {
		if cmd.skipTablesList[i] != w {
			t.Errorf("skipTablesList[%d] = %q, want %q", i, cmd.skipTablesList[i], w)
		}
	}
}

// TestParseSkipList_WrongSchema verifies that a schema-qualified entry with a
// mismatched schema returns an error.
func TestParseSkipList_WrongSchema(t *testing.T) {
	cmd := NewSchemaDiffTask()
	cmd.SchemaName = "public"
	cmd.SkipTables = "other_schema.orders"
	err := cmd.parseSkipList()
	if err == nil {
		t.Fatal("expected error for mismatched schema, got nil")
	}
	if !strings.Contains(err.Error(), "does not match target schema") {
		t.Errorf("error = %q, want it to mention schema mismatch", err.Error())
	}
}

// TestParseSkipList_MixedQualifiedAndBare verifies that a mix of
// schema-qualified and bare table names is handled correctly.
func TestParseSkipList_MixedQualifiedAndBare(t *testing.T) {
	cmd := NewSchemaDiffTask()
	cmd.SchemaName = "myschema"
	cmd.SkipTables = "myschema.orders,audit_log,myschema.sessions"
	if err := cmd.parseSkipList(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []string{"orders", "audit_log", "sessions"}
	if len(cmd.skipTablesList) != len(want) {
		t.Fatalf("skipTablesList = %v, want %v", cmd.skipTablesList, want)
	}
	for i, w := range want {
		if cmd.skipTablesList[i] != w {
			t.Errorf("skipTablesList[%d] = %q, want %q", i, cmd.skipTablesList[i], w)
		}
	}
}

// TestParseSkipList_WhitespaceHandling verifies that leading/trailing
// whitespace is trimmed and empty entries are dropped.
func TestParseSkipList_WhitespaceHandling(t *testing.T) {
	cmd := NewSchemaDiffTask()
	cmd.SchemaName = "public"
	cmd.SkipTables = " orders , public.audit_log "
	if err := cmd.parseSkipList(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []string{"orders", "audit_log"}
	if len(cmd.skipTablesList) != len(want) {
		t.Fatalf("skipTablesList = %v, want %v", cmd.skipTablesList, want)
	}
	for i, w := range want {
		if cmd.skipTablesList[i] != w {
			t.Errorf("skipTablesList[%d] = %q, want %q", i, cmd.skipTablesList[i], w)
		}
	}
}

// TestParseSkipList_EmptyLinesInFile verifies that blank lines in a skip file
// are silently ignored.
func TestParseSkipList_EmptyLinesInFile(t *testing.T) {
	path := writeSkipFile(t, "orders", "", "audit_log", "")
	cmd := NewSchemaDiffTask()
	cmd.SchemaName = "public"
	cmd.SkipFile = path
	if err := cmd.parseSkipList(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []string{"orders", "audit_log"}
	if len(cmd.skipTablesList) != len(want) {
		t.Fatalf("skipTablesList = %v (len=%d), want %v", cmd.skipTablesList, len(cmd.skipTablesList), want)
	}
}

// TestParseSkipList_TrailingComma verifies that a trailing comma doesn't create
// a phantom empty entry.
func TestParseSkipList_TrailingComma(t *testing.T) {
	cmd := NewSchemaDiffTask()
	cmd.SchemaName = "public"
	cmd.SkipTables = "orders,"
	if err := cmd.parseSkipList(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(cmd.skipTablesList) != 1 {
		t.Fatalf("skipTablesList = %v (len=%d), want 1 entry", cmd.skipTablesList, len(cmd.skipTablesList))
	}
	if cmd.skipTablesList[0] != "orders" {
		t.Errorf("skipTablesList[0] = %q, want %q", cmd.skipTablesList[0], "orders")
	}
}

// TestParseSkipList_EmptyTableAfterSchema verifies that a schema-qualified
// entry with an empty table name (e.g. "public.") returns an error.
func TestParseSkipList_EmptyTableAfterSchema(t *testing.T) {
	cmd := NewSchemaDiffTask()
	cmd.SchemaName = "public"
	cmd.SkipTables = "public."
	err := cmd.parseSkipList()
	if err == nil {
		t.Fatal("expected error for empty table name after schema qualifier, got nil")
	}
	if !strings.Contains(err.Error(), "missing table name") {
		t.Errorf("error = %q, want it to mention missing table name", err.Error())
	}
}

// TestValidate_StructureModeRejectsExplicitHTMLOutput verifies that
// --output=html is rejected for --compare=structure: structure mode has no
// per-table diff files to render as html, only findings.
func TestValidate_StructureModeRejectsExplicitHTMLOutput(t *testing.T) {
	cmd := NewSchemaDiffTask()
	cmd.ClusterName = "c1"
	cmd.SchemaName = "public"
	cmd.Nodes = "n1,n2"
	cmd.Compare = CompareStructure
	cmd.Output = "html"
	err := cmd.Validate()
	if err == nil {
		t.Fatal("expected an error for --output=html with --compare=structure, got nil")
	}
	if !strings.Contains(err.Error(), "not supported with --compare=structure") {
		t.Errorf("error = %q, want it to mention --compare=structure", err.Error())
	}
}

// TestValidate_StructureModeRejectsAnyExplicitNonJSONOutput verifies that
// a value that is not none, json or html is rejected too.
func TestValidate_StructureModeRejectsAnyExplicitNonJSONOutput(t *testing.T) {
	cmd := NewSchemaDiffTask()
	cmd.ClusterName = "c1"
	cmd.SchemaName = "public"
	cmd.Nodes = "n1,n2"
	cmd.Compare = CompareStructure
	cmd.Output = "xml"
	err := cmd.Validate()
	if err == nil {
		t.Fatal("expected an error for --output=xml with --compare=structure, got nil")
	}
	if !strings.Contains(err.Error(), "invalid output") {
		t.Errorf("error = %q, want it to mention the invalid output", err.Error())
	}
}

// TestValidate_StructureModeAllowsDefaultOutputValue verifies that a run
// that does not pass --output is accepted: the default is none, which
// prints the text report.
func TestValidate_StructureModeAllowsDefaultOutputValue(t *testing.T) {
	cmd := NewSchemaDiffTask()
	cmd.ClusterName = "c1"
	cmd.SchemaName = "public"
	cmd.Nodes = "n1,n2"
	cmd.Compare = CompareStructure
	cmd.Output = ""
	if err := cmd.Validate(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestValidate_StructureModeAllowsExplicitJSONOutput verifies the one
// explicit value structure mode does support.
func TestValidate_StructureModeAllowsExplicitJSONOutput(t *testing.T) {
	cmd := NewSchemaDiffTask()
	cmd.ClusterName = "c1"
	cmd.SchemaName = "public"
	cmd.Nodes = "n1,n2"
	cmd.Compare = CompareStructure
	cmd.Output = "json"
	if err := cmd.Validate(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestValidate_DataModeIgnoresOutputCompareGuard verifies the guard is
// specific to --compare=structure: the default per-table data diff has
// always accepted --output=html and must keep doing so.
func TestValidate_DataModeIgnoresOutputCompareGuard(t *testing.T) {
	cmd := NewSchemaDiffTask()
	cmd.ClusterName = "c1"
	cmd.SchemaName = "public"
	cmd.Nodes = "n1,n2"
	cmd.Compare = CompareData
	cmd.Output = "html"
	if err := cmd.Validate(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestStructureDiffReport_JSONFieldNames pins the --output=json wire format:
// a script parsing this depends on these exact key names, so a rename here
// would be a breaking change that should show up as a failing test, not
// silently ship.
func TestStructureDiffReport_JSONFieldNames(t *testing.T) {
	report := StructureDiffReport{
		Schema: "public",
		Nodes:  []string{"n1", "n2"},
		MissingTables: []MissingTableInfo{
			{Table: "public.foo", PresentOn: []string{"n1"}, MissingFrom: []string{"n2"}},
		},
		Comparisons: []StructureComparisonReport{
			{
				NodeA: "n1", NodeB: "n2",
				Divergences: []schema.Divergence{
					{
						Object: "public.t.x", Kind: "column", Property: "type",
						NodeA: "n1", NodeB: "n2", ValueOnA: "integer", ValueOnB: "bigint",
						Rank: schema.RankNarrowed, NarrowSide: "n1",
					},
				},
			},
		},
		ExitCode: schema.ExitNarrowed,
	}

	encoded, err := json.Marshal(report)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	var decoded map[string]any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	for _, key := range []string{"schema", "nodes", "missing_tables", "comparisons", "exit_code"} {
		if _, ok := decoded[key]; !ok {
			t.Errorf("encoded report is missing top-level key %q: %s", key, encoded)
		}
	}

	comparisons, _ := decoded["comparisons"].([]any)
	if len(comparisons) != 1 {
		t.Fatalf("comparisons = %v, want 1 entry", comparisons)
	}
	comparison, _ := comparisons[0].(map[string]any)
	for _, key := range []string{"node_a", "node_b", "divergences"} {
		if _, ok := comparison[key]; !ok {
			t.Errorf("comparison entry is missing key %q: %s", key, encoded)
		}
	}

	divs, _ := comparison["divergences"].([]any)
	if len(divs) != 1 {
		t.Fatalf("divergences = %v, want 1 entry", divs)
	}
	div, _ := divs[0].(map[string]any)
	for _, key := range []string{
		"object", "kind", "property", "node_a", "node_b",
		"value_on_a", "value_on_b", "rank", "narrow_side",
	} {
		if _, ok := div[key]; !ok {
			t.Errorf("divergence entry is missing key %q: %s", key, encoded)
		}
	}
}

// TestStructureDiffReport_OmitsEmptyMissingTables verifies missing_tables is
// left out entirely (not printed as null or []) when nothing was missing -
// the common case, and the one that should read as clean JSON.
func TestStructureDiffReport_OmitsEmptyMissingTables(t *testing.T) {
	report := StructureDiffReport{
		Schema:      "public",
		Nodes:       []string{"n1", "n2"},
		Comparisons: []StructureComparisonReport{{NodeA: "n1", NodeB: "n2"}},
		ExitCode:    schema.ExitIdentical,
	}
	encoded, err := json.Marshal(report)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if strings.Contains(string(encoded), "missing_tables") {
		t.Errorf("expected missing_tables to be omitted when empty, got: %s", encoded)
	}
}

// TestSchemaDiffRunChecks_OneSelectedNode verifies that a node list that the
// cluster config resolves to one node fails before any node is read. Nothing
// listens on the address of the only node, so a check that comes after the
// first connection ends with a connection error instead.
func TestSchemaDiffRunChecks_OneSelectedNode(t *testing.T) {
	service := filepath.Join(t.TempDir(), "pg_service.conf")
	content := "[onenode.n1]\nhost=127.0.0.1\nport=1\ndbname=ace\nuser=ace\n"
	if err := os.WriteFile(service, []byte(content), 0o600); err != nil {
		t.Fatalf("write service file: %v", err)
	}
	t.Setenv("ACE_PGSERVICEFILE", service)

	task := NewSchemaDiffTask()
	task.ClusterName = "onenode"
	task.SchemaName = "public"
	task.Nodes = "all"
	err := task.RunChecks(true)
	if err == nil || !strings.Contains(err.Error(), "at least two nodes") {
		t.Fatalf("RunChecks = %v, want an error about at least two nodes", err)
	}
}

// TestValidate_MoreThanThreeNodes verifies that a list of node names has no
// upper limit: table-diff and schema-diff accept it and select every node of
// it, as they do for "all".
func TestValidate_MoreThanThreeNodes(t *testing.T) {
	names := []string{"n1", "n2", "n3", "n4", "n5"}
	var content strings.Builder
	for _, n := range names {
		fmt.Fprintf(&content, "[fivenode.%s]\nhost=127.0.0.1\nport=1\ndbname=ace\nuser=ace\n", n)
	}
	service := filepath.Join(t.TempDir(), "pg_service.conf")
	if err := os.WriteFile(service, []byte(content.String()), 0o600); err != nil {
		t.Fatalf("write service file: %v", err)
	}
	t.Setenv("ACE_PGSERVICEFILE", service)
	cfg := &config.Config{}
	cfg.TableDiff.MinBlockSize = 1
	cfg.TableDiff.MaxBlockSize = 1000000
	config.Set(cfg)
	t.Cleanup(func() { config.Set(nil) })

	for _, nodes := range []string{strings.Join(names, ","), "all"} {
		td := NewTableDiffTask()
		td.ClusterName = "fivenode"
		td.QualifiedTableName = "public.t"
		td.BlockSize = 1000
		td.ConcurrencyFactor = 1
		td.Nodes = nodes
		if err := td.Validate(); err != nil {
			t.Fatalf("table-diff --nodes %s: %v", nodes, err)
		}
		if len(td.ClusterNodes) != len(names) {
			t.Errorf("table-diff --nodes %s selected %d node(s), want %d", nodes, len(td.ClusterNodes), len(names))
		}

		sd := NewSchemaDiffTask()
		sd.ClusterName = "fivenode"
		sd.SchemaName = "public"
		sd.Nodes = nodes
		if err := sd.Validate(); err != nil {
			t.Fatalf("schema-diff --nodes %s: %v", nodes, err)
		}
		if err := sd.selectNodes("schema-diff"); err != nil {
			t.Fatalf("selectNodes --nodes %s: %v", nodes, err)
		}
		if len(sd.ClusterNodes) != len(names) {
			t.Errorf("schema-diff --nodes %s selected %d node(s), want %d", nodes, len(sd.ClusterNodes), len(names))
		}
	}
}

// TestTableSetKeepsSelectedNodes verifies that a run that compares many tables
// reads the cluster configuration once: after the nodes are selected, the
// comparison of a table works with them also when the configuration is gone.
// Nothing listens on the address of the nodes, so this comparison ends with a
// connection error. A run of a schedule selects its nodes again.
func TestTableSetKeepsSelectedNodes(t *testing.T) {
	service := filepath.Join(t.TempDir(), "pg_service.conf")
	content := "[twonode.n1]\nhost=127.0.0.1\nport=1\ndbname=one\nuser=ace\n" +
		"[twonode.n2]\nhost=127.0.0.1\nport=1\ndbname=two\nuser=ace\n"
	if err := os.WriteFile(service, []byte(content), 0o600); err != nil {
		t.Fatalf("write service file: %v", err)
	}
	t.Setenv("ACE_PGSERVICEFILE", service)

	task := NewSchemaDiffTask()
	task.ClusterName = "twonode"
	task.SchemaName = "public"
	task.Nodes = "all"
	task.UseBlockLists = true
	if err := task.selectNodes("schema-diff"); err != nil {
		t.Fatalf("selectNodes: %v", err)
	}
	if err := os.WriteFile(service, nil, 0o600); err != nil {
		t.Fatalf("clear service file: %v", err)
	}

	table := task.newTableDiff("public.t1")
	err := task.diffTable(table)
	if err == nil || !strings.Contains(err.Error(), "on node n1") {
		t.Fatalf("diffTable = %v, want an error from node n1", err)
	}
	if got := types.NodeNames(table.ClusterNodes); !slices.Equal(got, []string{"n1", "n2"}) {
		t.Fatalf("nodes of the table = %v, want n1 and n2", got)
	}
	if clone := task.CloneForSchedule(context.Background()); clone.ClusterNodes != nil {
		t.Fatalf("a run of a schedule starts with the nodes %v, want none", types.NodeNames(clone.ClusterNodes))
	}
}

// TestSchemaStructureDiff_ReadsEverySelectedNode verifies that structure mode
// reads every node that the cluster config selected. Nothing listens on the
// address of the nodes, so a run that reads a table on the selected nodes ends
// with a connection error, and a run that skips the nodes reports an identical
// schema.
func TestSchemaStructureDiff_ReadsEverySelectedNode(t *testing.T) {
	service := filepath.Join(t.TempDir(), "pg_service.conf")
	content := "[twonode.n1]\nhost=127.0.0.1\nport=1\ndbname=ace\nuser=ace\n" +
		"[twonode.n2]\nhost=127.0.0.1\nport=1\ndbname=ace\nuser=ace\n"
	if err := os.WriteFile(service, []byte(content), 0o600); err != nil {
		t.Fatalf("write service file: %v", err)
	}
	t.Setenv("ACE_PGSERVICEFILE", service)

	task := NewSchemaDiffTask()
	task.ClusterName = "twonode"
	task.SchemaName = "public"
	task.Nodes = "all"
	if err := task.selectNodes("schema-diff"); err != nil {
		t.Fatalf("selectNodes: %v", err)
	}
	if len(task.ClusterNodes) != 2 {
		t.Fatalf("cluster config selected %d node(s), want 2", len(task.ClusterNodes))
	}
	task.tableList = []queries.QualifiedName{{Schema: "public", Name: "t1"}}

	err := task.schemaStructureDiff()
	if err == nil || !strings.Contains(err.Error(), "on node n1") {
		t.Fatalf("schemaStructureDiff = %v, want an error from node n1", err)
	}
}

// TestSchemaObjectCountsSkipTables checks that a --ddl-only run does not
// count a table named by the skip list, nor the indexes of that table, even
// when only some nodes have the table.
func TestSchemaObjectCountsSkipTables(t *testing.T) {
	n1Indexes := []queries.IndexName{
		{Name: "excluded_pkey", Table: "excluded"},
		{Name: "same_pkey", Table: "same"},
	}
	n2Indexes := []queries.IndexName{{Name: "same_pkey", Table: "same"}}

	tests := []struct {
		name      string
		skip      string
		want      utils.RunCounts
		wantCode  int
		wantTable []string
	}{
		{
			name:      "excluded",
			skip:      "public.excluded",
			want:      utils.RunCounts{Compared: 2, Identical: 2},
			wantCode:  0,
			wantTable: []string{"same"},
		},
		{
			name:      "not excluded",
			want:      utils.RunCounts{Compared: 2, Identical: 2, Missing: 2},
			wantCode:  utils.ExitDifferences,
			wantTable: []string{"excluded", "same"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cmd := NewSchemaDiffTask()
			cmd.SchemaName = "public"
			cmd.SkipTables = tt.skip
			if err := cmd.parseSkipList(); err != nil {
				t.Fatalf("parseSkipList: %v", err)
			}
			n1 := newSchemaObjects([]string{"excluded", "same"}, nil, nil, n1Indexes, cmd.skipsTable)
			n2 := newSchemaObjects([]string{"same"}, nil, nil, n2Indexes, cmd.skipsTable)
			if strings.Join(n1.Tables, ",") != strings.Join(tt.wantTable, ",") {
				t.Fatalf("tables of n1 = %v, want %v", n1.Tables, tt.wantTable)
			}

			s := utils.NewRunSummary("schema-diff", "public")
			countSchemaObjects(s, []NodeSchemaReport{
				{NodeName: "n1", Objects: *n1},
				{NodeName: "n2", Objects: *n2},
			})
			s.Settle(nil)
			if s.Counts != tt.want || s.ExitCode != tt.wantCode {
				t.Fatalf("counts = %+v, exit code = %d, want %+v and %d", s.Counts, s.ExitCode, tt.want, tt.wantCode)
			}
		})
	}
}

// TestSchemaObjectCountsNoObjects checks that schema-diff --ddl-only that
// compares nodes with no objects to count still has a verdict: a node that
// could not be read then makes the run partial, as it does when there are
// objects. A single report compares nothing and gives no verdict.
func TestSchemaObjectCountsNoObjects(t *testing.T) {
	cmd := NewSchemaDiffTask()
	cmd.SchemaName = "public"
	cmd.SkipTables = "public.excluded"
	if err := cmd.parseSkipList(); err != nil {
		t.Fatalf("parseSkipList: %v", err)
	}
	indexes := []queries.IndexName{{Name: "excluded_pkey", Table: "excluded"}}
	empty := func() NodeSchemaReport {
		return NodeSchemaReport{Objects: *newSchemaObjects([]string{"excluded"}, nil, nil, indexes, cmd.skipsTable)}
	}

	tests := []struct {
		name       string
		reports    int
		wantStatus string
		wantCode   int
	}{
		{name: "two nodes", reports: 2, wantStatus: utils.RunPartial, wantCode: utils.ExitIncomplete},
		{name: "one node", reports: 1, wantStatus: utils.RunError, wantCode: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var reports []NodeSchemaReport
			for i := 0; i < tt.reports; i++ {
				reports = append(reports, empty())
			}
			s := utils.NewRunSummary("schema-diff", "public")
			countSchemaObjects(s, reports)
			s.AddFailure("node n3", errors.New("connection refused"))
			s.Settle(nil)
			if s.Counts != (utils.RunCounts{}) {
				t.Fatalf("counts = %+v, want none", s.Counts)
			}
			if s.Status != tt.wantStatus || s.ExitCode != tt.wantCode {
				t.Fatalf("status = %q, exit code = %d, want %q and %d", s.Status, s.ExitCode, tt.wantStatus, tt.wantCode)
			}
		})
	}
}

// TestSchemaObjectDiffTooFewReadableNodes checks that schema-diff --ddl-only
// that can read fewer than two of the selected nodes compares nothing and
// ends with an error and exit code 1, not with a partial result.
func TestSchemaObjectDiffTooFewReadableNodes(t *testing.T) {
	nodes := []types.Node{
		{Name: "n1", Host: "127.0.0.1", Port: "1", Database: types.Database{DBName: "postgres", DBUser: "ace"}},
		{Name: "n2", Host: "127.0.0.1", Port: "1", Database: types.Database{DBName: "postgres", DBUser: "ace"}},
	}
	s := utils.NewRunSummary("schema-diff", "public")
	task := NewSchemaDiffTask()
	task.SchemaName = "public"
	task.RunSummary = s
	task.ClusterNodes = nodes

	err := task.schemaObjectDiff()
	if err == nil {
		t.Fatal("schemaObjectDiff = nil, want an error")
	}
	s.Settle(err)
	if s.Status != utils.RunError || s.ExitCode != 1 {
		t.Fatalf("status = %q, exit code = %d, want %q and 1", s.Status, s.ExitCode, utils.RunError)
	}
	if s.Counts.Compared != 0 {
		t.Fatalf("compared = %d, want 0", s.Counts.Compared)
	}
}

// A run that starts no table-diff does not check the settings that only a
// table-diff uses.
func TestSchemaDiffChecksTableDiffOnlyForRows(t *testing.T) {
	cfg := &config.Config{}
	cfg.TableDiff.MaxHTMLRows = -1
	for _, tc := range []struct {
		name    string
		opts    SchemaDiffOptions
		refused bool
	}{
		{"rows", SchemaDiffOptions{}, true},
		{"ddl only", SchemaDiffOptions{DDLOnly: true}, false},
		{"structure", SchemaDiffOptions{Compare: CompareStructure}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := NewSchemaDiffTask()
			cmd.ClusterName, cmd.SchemaName, cmd.Nodes = "c", "s", "n1,n2"
			cmd.SchemaDiffOptions = tc.opts
			if err := cmd.CheckOptions(cfg); (err != nil) != tc.refused {
				t.Fatalf("got error %v, want an error: %v", err, tc.refused)
			}
		})
	}
}
