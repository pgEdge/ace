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

package common

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestRunSummarySettle(t *testing.T) {
	busy := &TableBusyError{Node: "n1", Table: "public.t"}
	pgErr := fmt.Errorf("checks failed: %w", &pgconn.PgError{Code: "42P01", Message: "relation does not exist"})
	tests := []struct {
		name       string
		build      func(s *RunSummary)
		err        error
		wantStatus string
		wantCode   int
		wantFail   int
		wantResult int
	}{
		{name: "identical", build: func(s *RunSummary) { s.AddTable("", nil) },
			wantStatus: RunIdentical, wantCode: 0, wantResult: 0},
		{name: "differences", build: func(s *RunSummary) { s.AddTable("dir", map[string]int{"n1/n2": 3}) },
			wantStatus: RunDifferences, wantCode: ExitDifferences, wantResult: ExitDifferences},
		{name: "missing object", build: func(s *RunSummary) { s.Counts.Missing = 1 },
			wantStatus: RunDifferences, wantCode: ExitDifferences, wantResult: ExitDifferences},
		{name: "failed object and differences", build: func(s *RunSummary) {
			s.AddTable("dir", nil)
			s.AddFailure("public.u", errors.New("no primary key found"))
		}, wantStatus: RunPartial, wantCode: ExitIncomplete, wantFail: 1, wantResult: ExitIncomplete},
		{name: "incomplete error", build: func(s *RunSummary) { s.AddTable("", nil) },
			err:        &ExitCodeError{Code: ExitIncomplete, Err: errors.New("CDC not read")},
			wantStatus: RunPartial, wantCode: ExitIncomplete, wantFail: 1, wantResult: ExitIncomplete},
		{name: "error", err: pgErr,
			wantStatus: RunError, wantCode: 1, wantFail: 1, wantResult: 1},
		{name: "table busy", err: busy,
			wantStatus: RunError, wantCode: ExitTableBusy, wantFail: 1, wantResult: ExitTableBusy},
		{name: "rank", build: func(s *RunSummary) { s.Rank = 32 },
			err:        &ExitCodeError{Code: 32, Err: errors.New("1 divergence(s) found")},
			wantStatus: RunDifferences, wantCode: 32, wantResult: 32},
		{name: "rank and another error", build: func(s *RunSummary) { s.Rank = 32 },
			err:        errors.New(`interrupted by signal "interrupt"`),
			wantStatus: RunError, wantCode: 1, wantFail: 1, wantResult: 1},
		{name: "failed object only", build: func(s *RunSummary) {
			s.AddFailure("public.u", errors.New("no primary key found"))
		}, wantStatus: RunError, wantCode: 1, wantFail: 1, wantResult: 1},
		{name: "incomplete error without a compared object", build: func(s *RunSummary) {
			s.AddFailure("public.u", errors.New("no primary key found"))
		}, err: &IncompleteError{Err: errors.New("1 table(s) failed")},
			wantStatus: RunError, wantCode: 1, wantFail: 1, wantResult: 1},
		{name: "verdict without objects", build: func(s *RunSummary) { s.Verdict = true },
			wantStatus: RunIdentical, wantCode: 0, wantResult: 0},
		{name: "failure and a verdict without objects", build: func(s *RunSummary) {
			s.Verdict = true
			s.AddFailure("node n3", errors.New("connection refused"))
		}, wantStatus: RunPartial, wantCode: ExitIncomplete, wantFail: 1, wantResult: ExitIncomplete},
		{name: "failed object and missing object", build: func(s *RunSummary) {
			s.Counts.Missing = 1
			s.AddFailure("public.u", errors.New("no primary key found"))
		}, err: &IncompleteError{Err: errors.New("1 table(s) failed")},
			wantStatus: RunPartial, wantCode: ExitIncomplete, wantFail: 1, wantResult: ExitIncomplete},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := NewRunSummary("table-diff", "public.t")
			if tt.build != nil {
				tt.build(s)
			}
			s.Settle(tt.err)
			if s.Status != tt.wantStatus || s.ExitCode != tt.wantCode {
				t.Fatalf("status %s, exit code %d; want %s, %d", s.Status, s.ExitCode, tt.wantStatus, tt.wantCode)
			}
			if len(s.Failures) != tt.wantFail {
				t.Fatalf("failures = %+v, want %d", s.Failures, tt.wantFail)
			}
			result := s.Result()
			if got := ExitCodeOf(result); got != tt.wantResult {
				t.Fatalf("exit code of the result = %d, want %d", got, tt.wantResult)
			}
			// A result without an error to report wraps no error, so that
			// nothing is logged for it.
			var withCode *ExitCodeError
			silent := errors.As(result, &withCode) && withCode.Err == nil
			if silent != (tt.err == nil && tt.wantStatus == RunDifferences) {
				t.Fatalf("result %v: silent = %v", result, silent)
			}
		})
	}
}

func TestRunSummaryFailureSQLState(t *testing.T) {
	err := fmt.Errorf("checks failed: %w", &pgconn.PgError{Code: "42501", Message: "permission denied"})
	f := NewRunFailure("public.t", err)
	if f.SQLState != "42501" || f.Object != "public.t" || f.Message != err.Error() {
		t.Fatalf("failure = %+v", f)
	}
	if f := NewRunFailure("public.t", errors.New("plain")); f.SQLState != "" {
		t.Fatalf("SQLSTATE of a plain error = %q, want none", f.SQLState)
	}
}

func TestRunSummaryWrite(t *testing.T) {
	base := filepath.Join(t.TempDir(), DiffResultBase("public", "t", time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)))
	s := NewRunSummary("table-diff", "public.t")
	s.AddTable(base, map[string]int{"n1/n2": 2, "n1/n3": 1})
	s.Settle(nil)

	path, err := s.Write(base)
	if err != nil {
		t.Fatal(err)
	}
	if path != base+RunSummarySuffix {
		t.Fatalf("path = %s, want %s", path, base+RunSummarySuffix)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != SecureFileMode {
		t.Fatalf("mode = %v, want %v", info.Mode().Perm(), SecureFileMode)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"command", "target", "status", "exit_code", "counts", "rows_different", "results", "failures"} {
		if _, ok := got[key]; !ok {
			t.Errorf("the summary has no %q field: %s", key, data)
		}
	}
	if got["status"] != RunDifferences || got["exit_code"] != float64(ExitDifferences) || got["rows_different"] != float64(3) {
		t.Fatalf("summary = %s", data)
	}
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("the directory has %d entries, want only the summary", len(entries))
	}
}

func TestSummaryBase(t *testing.T) {
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	if got := SummaryBase("schema-diff", "public", now); got != "schema-diff_public-20261221120000" {
		t.Fatalf("SummaryBase = %s", got)
	}
	if got := SummaryBase("spock-diff", "", now); got != "spock-diff-20261221120000" {
		t.Fatalf("SummaryBase = %s", got)
	}
	if got := SummaryBase("table-rerun", "a/b", now); got != "table-rerun_a_b-20261221120000" {
		t.Fatalf("SummaryBase = %s", got)
	}
}

func TestRunSummaryWriteFreeName(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "public_t_diffs-20261221120000")

	// Two runs in the same second: the second summary gets a number.
	first, err := NewRunSummary("table-diff", "public.t").Write(base)
	if err != nil {
		t.Fatal(err)
	}
	second, err := NewRunSummary("table-diff", "public.t").Write(base)
	if err != nil {
		t.Fatal(err)
	}
	if first != base+RunSummarySuffix || second != base+"_2"+RunSummarySuffix {
		t.Fatalf("paths = %s, %s", first, second)
	}

	// A result directory of another run takes the name too.
	other := filepath.Join(dir, "public_u_diffs-20261221120000")
	if err := os.Mkdir(other, 0o700); err != nil {
		t.Fatal(err)
	}
	got, err := NewRunSummary("table-diff", "public.u").Write(other)
	if err != nil {
		t.Fatal(err)
	}
	if got != other+"_2"+RunSummarySuffix {
		t.Fatalf("path next to a result of another run = %s", got)
	}

	// The result directory of the run itself does not.
	own := NewRunSummary("table-diff", "public.u")
	own.AddTable(other, nil)
	if got, err = own.Write(other); err != nil {
		t.Fatal(err)
	}
	if got != other+RunSummarySuffix {
		t.Fatalf("path next to the result of the run = %s", got)
	}
}

// TestDecideIncompleteWithoutFailure checks that an error with the exit code
// ExitIncomplete makes a run partial even when the run recorded no failure,
// and that Decide changes nothing in the summary.
func TestDecideIncompleteWithoutFailure(t *testing.T) {
	s := NewRunSummary("mtree table-diff", "public.t")
	s.AddTable("", nil)
	runErr := &ExitCodeError{Code: ExitIncomplete, Err: errors.New("CDC not read")}
	o := Decide(s, runErr)
	if o.Status != RunPartial || o.ExitCode != ExitIncomplete || o.Err != runErr {
		t.Fatalf("outcome = %+v, want partial with exit code %d and the error of the run", o, ExitIncomplete)
	}
	if len(s.Failures) != 0 || s.Status != "" {
		t.Fatalf("summary changed: %+v", s)
	}
}
