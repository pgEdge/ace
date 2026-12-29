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
	"errors"
	"fmt"
	"strings"
	"testing"

	utils "github.com/pgedge/ace/pkg/common"
)

func noSelect(table, node string) error {
	return &NoSelectPrivilegeError{User: "u", Table: table, Node: node}
}

func TestSkipIfUnreadable(t *testing.T) {
	var s DiffSummary

	// RunChecks may wrap the error on its way out.
	wrapped := fmt.Errorf("checks failed: %w", noSelect("public.t", "n2"))
	if !s.SkipIfUnreadable("public.t", wrapped, true) {
		t.Fatal("a wrapped NoSelectPrivilegeError should be skipped")
	}
	if s.SkipIfUnreadable("public.u", errors.New("no primary key found"), true) {
		t.Fatal("other errors should not be skipped")
	}

	want := []string{"public.t (no SELECT privilege on n2)"}
	if len(s.SkippedTables) != 1 || s.SkippedTables[0] != want[0] {
		t.Fatalf("SkippedTables = %q, want %q", s.SkippedTables, want)
	}
	if len(s.UnreadableTables) != 1 || s.UnreadableTables[0].Table != "public.t" {
		t.Fatalf("UnreadableTables = %v, want public.t only", s.UnreadableTables)
	}
}

func TestPrintAndFinalizeWithPrivilegeSkips(t *testing.T) {
	tests := []struct {
		name    string
		summary func() *DiffSummary
		wantErr string // empty means no error
	}{
		{
			name: "skips and a compared table",
			summary: func() *DiffSummary {
				s := &DiffSummary{MatchedTables: []string{"public.a"}}
				s.SkipIfUnreadable("public.b", noSelect("public.b", "n1"), true)
				return s
			},
		},
		{
			name: "skips and a table with differences",
			summary: func() *DiffSummary {
				s := &DiffSummary{DifferedTables: []string{"public.a"}}
				s.SkipIfUnreadable("public.b", noSelect("public.b", "n1"), true)
				return s
			},
		},
		{
			name: "only skips",
			summary: func() *DiffSummary {
				s := &DiffSummary{}
				s.SkipIfUnreadable("public.b", noSelect("public.b", "n1"), true)
				return s
			},
			wantErr: "compared no tables",
		},
		{
			name: "skips and a missing table",
			summary: func() *DiffSummary {
				s := &DiffSummary{MissingTables: []MissingTableInfo{{Table: "public.a"}}}
				s.SkipIfUnreadable("public.b", noSelect("public.b", "n1"), true)
				return s
			},
			wantErr: "compared no tables",
		},
		{
			name: "skips, a missing table and a compared table",
			summary: func() *DiffSummary {
				s := &DiffSummary{
					MatchedTables: []string{"public.c"},
					MissingTables: []MissingTableInfo{{Table: "public.a"}},
				}
				s.SkipIfUnreadable("public.b", noSelect("public.b", "n1"), true)
				return s
			},
		},
		{
			name: "a failed table and a missing table",
			summary: func() *DiffSummary {
				return &DiffSummary{
					MissingTables: []MissingTableInfo{{Table: "public.b"}},
					FailedTables: []FailedTableInfo{
						{Table: "public.a", Err: errors.New("no primary key found")},
					},
				}
			},
			wantErr: "1 table(s) failed",
		},
		{
			// --skip-tables entries are the user's choice, not a privilege
			// problem, so skipping everything that way still succeeds.
			name: "only skip-list skips",
			summary: func() *DiffSummary {
				return &DiffSummary{SkippedTables: []string{"public.b"}}
			},
		},
		{
			name: "skips and a failed table",
			summary: func() *DiffSummary {
				s := &DiffSummary{FailedTables: []FailedTableInfo{
					{Table: "public.a", Err: errors.New("no primary key found")},
				}}
				s.SkipIfUnreadable("public.b", noSelect("public.b", "n1"), true)
				return s
			},
			wantErr: "1 table(s) failed",
		},
		{
			name: "a failed table and a compared table",
			summary: func() *DiffSummary {
				return &DiffSummary{MatchedTables: []string{"public.b"}, FailedTables: []FailedTableInfo{
					{Table: "public.a", Err: errors.New("no primary key found")},
				}}
			},
			wantErr: "1 table(s) failed",
		},
		{
			name: "an incomplete comparison",
			summary: func() *DiffSummary {
				return &DiffSummary{MatchedTables: []string{"public.b"}, IncompleteTables: []FailedTableInfo{
					{Table: "public.b", Err: errors.New("another process read the slot")},
				}}
			},
			wantErr: "is not complete: [public.b]",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.summary().PrintAndFinalize("Schema diff", "schema public")
			switch {
			case tt.wantErr == "" && err != nil:
				t.Fatalf("unexpected error: %v", err)
			case tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)):
				t.Fatalf("error = %v, want one containing %q", err, tt.wantErr)
			case tt.wantErr != "" && utils.ExitCodeOf(err) != utils.ExitIncomplete:
				t.Fatalf("exit code of %v = %d, want %d", err, utils.ExitCodeOf(err), utils.ExitIncomplete)
			}
		})
	}
}

func TestFillRunSummary(t *testing.T) {
	s := &DiffSummary{
		MatchedTables:  []string{"public.a", "public.b"},
		DifferedTables: []string{"public.c"},
		FailedTables:   []FailedTableInfo{{Table: "public.d", Err: errors.New("no primary key found")}},
		MissingTables:  []MissingTableInfo{{Table: "public.e"}},
		SkippedTables:  []string{"public.f"},
		ResultDirs:     []string{"public_c_diffs-20261221120000"},
		RowsDifferent:  7,
	}
	s.SkipIfUnreadable("public.g", noSelect("public.g", "n1"), true)

	r := utils.NewRunSummary("schema-diff", "public")
	s.FillRunSummary(r)

	want := utils.RunCounts{Compared: 3, Identical: 2, Different: 1, Failed: 2, Missing: 1}
	if r.Counts != want {
		t.Fatalf("Counts = %+v, want %+v", r.Counts, want)
	}
	if len(r.Failures) != 2 || r.Failures[0].Object != "public.d" || r.Failures[1].Object != "public.g" {
		t.Fatalf("Failures = %+v, want public.d and public.g", r.Failures)
	}
	if r.RowsDifferent == nil || *r.RowsDifferent != 7 {
		t.Fatalf("RowsDifferent = %v, want 7", r.RowsDifferent)
	}
	if len(r.Results) != 1 || r.Results[0] != s.ResultDirs[0] {
		t.Fatalf("Results = %v, want %v", r.Results, s.ResultDirs)
	}

	// A table that the user cannot read makes the verdict incomplete, even
	// when the run itself ends without an error.
	r.Settle(nil)
	if r.Status != utils.RunPartial || r.ExitCode != utils.ExitIncomplete {
		t.Fatalf("status = %s, exit code = %d, want %s and %d", r.Status, r.ExitCode, utils.RunPartial, utils.ExitIncomplete)
	}
}

// TestFillRunSummaryIncomplete checks that a table whose comparison did not
// use all the data counts as compared and makes the run incomplete.
func TestFillRunSummaryIncomplete(t *testing.T) {
	s := &DiffSummary{
		MatchedTables:    []string{"public.a"},
		IncompleteTables: []FailedTableInfo{{Table: "public.a", Err: errors.New("another process read the slot")}},
	}
	r := utils.NewRunSummary("table-diff", "public.p")
	s.FillRunSummary(r)
	r.Settle(s.PrintAndFinalize("Table diff", "table public.p"))
	if want := (utils.RunCounts{Compared: 1, Identical: 1}); r.Counts != want {
		t.Fatalf("Counts = %+v, want %+v", r.Counts, want)
	}
	if r.Status != utils.RunPartial || r.ExitCode != utils.ExitIncomplete || len(r.Failures) != 1 {
		t.Fatalf("status = %s, exit code = %d, failures = %+v", r.Status, r.ExitCode, r.Failures)
	}
}
