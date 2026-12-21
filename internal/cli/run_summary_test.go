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

package cli

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	utils "github.com/pgedge/ace/pkg/common"
)

// TestRecoveredPanic checks that a panic of a command becomes an error with
// exit code 1 and the stack of the panic.
func TestRecoveredPanic(t *testing.T) {
	run := func() (err error) {
		defer func() { err = recovered(recover(), err) }()
		panic("boom")
	}
	err := run()
	if err == nil || !strings.HasPrefix(err.Error(), "panic: boom\n") || !strings.Contains(err.Error(), "goroutine ") {
		t.Fatalf("error = %v, want the panic and its stack", err)
	}
	if code := utils.ExitCodeOf(err); code != 1 {
		t.Fatalf("exit code = %d, want 1", code)
	}

	plain := errors.New("plain")
	if got := recovered(nil, plain); got != plain {
		t.Fatalf("recovered without a panic = %v, want the error itself", got)
	}
}

// TestRunSummaryFinish checks that a deferred finish turns a panic into an
// error with exit code 1, adds the facts and writes the summary file with
// the base name of the run.
func TestRunSummaryFinish(t *testing.T) {
	dir := t.TempDir()
	factsSeen := false
	run := func() (err error) {
		r := startRun("table-diff", "public.t", func(s *utils.RunSummary, err error) {
			factsSeen = err != nil
		}, func(time.Time) string { return filepath.Join(dir, "run") })
		defer r.finish(&err)
		panic("boom")
	}
	err := run()
	if code := utils.ExitCodeOf(err); code != 1 || !strings.HasPrefix(err.Error(), "panic: boom\n") {
		t.Fatalf("error = %v with exit code %d, want the panic with exit code 1", err, code)
	}
	if !factsSeen {
		t.Fatal("facts did not get the error of the run")
	}
	data, rerr := os.ReadFile(filepath.Join(dir, "run"+utils.RunSummarySuffix))
	if rerr != nil {
		t.Fatalf("read the summary: %v", rerr)
	}
	var s utils.RunSummary
	if uerr := json.Unmarshal(data, &s); uerr != nil {
		t.Fatalf("decode the summary: %v", uerr)
	}
	if s.Status != utils.RunError || s.ExitCode != 1 || s.Target != "public.t" {
		t.Fatalf("summary = %+v, want status error, exit code 1 and target public.t", s)
	}
}

// TestRunSummaryFinishDefaultBase checks that a run without a base name of
// its own writes the summary under a name from the command, the target and
// the start time, and that a run without an error has status identical and
// exit code 0.
func TestRunSummaryFinishDefaultBase(t *testing.T) {
	t.Chdir(t.TempDir())
	var r *runSummary
	run := func() (err error) {
		r = startRun("schema-diff", "public", nil, nil)
		defer r.finish(&err)
		return nil
	}
	if err := run(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	name := utils.SummaryBase("schema-diff", "public", r.start) + utils.RunSummarySuffix
	data, err := os.ReadFile(name)
	if err != nil {
		t.Fatalf("read the summary file %s: %v", name, err)
	}
	var s utils.RunSummary
	if err := json.Unmarshal(data, &s); err != nil {
		t.Fatalf("decode the summary: %v", err)
	}
	if s.Status != utils.RunIdentical || s.ExitCode != 0 {
		t.Fatalf("summary = %+v, want status identical and exit code 0", s)
	}
}

// summaryTask is a diff of one table that records the table as compared,
// with dir as its published result directory.
type summaryTask struct {
	dir   string
	added int
}

func (t *summaryTask) AddToSummary(s *utils.RunSummary) {
	t.added++
	s.AddTable(t.dir, nil)
}

func (t *summaryTask) ResultDir() string { return t.dir }

// TestTableFacts checks that the table of a diff of one table is counted as
// compared when the diff compared it, and as failed when an error stopped
// the run. A run that published its result and then ended with an error
// lists the result and counts the table as compared. A run that ends with
// an error has exit code 1 in both cases. A run that does not know its
// table has no object.
func TestTableFacts(t *testing.T) {
	incomplete := &utils.ExitCodeError{Code: utils.ExitIncomplete, Err: errors.New("incomplete")}
	stop := errors.New(`interrupted by signal "interrupt"`)
	const dir = "public_t_diffs-20261222120000"
	tests := []struct {
		name     string
		target   string
		dir      string
		err      error
		compared int
		failed   int
		status   string
		code     int
	}{
		{"no error", "public.t", "", nil, 1, 0, utils.RunIdentical, 0},
		{"differences", "public.t", dir, nil, 1, 0, utils.RunDifferences, utils.ExitDifferences},
		{"incomplete", "public.t", "", incomplete, 1, 0, utils.RunPartial, utils.ExitIncomplete},
		{"stopped", "public.t", "", errors.New("permission denied"), 0, 1, utils.RunError, 1},
		{"stopped after publish", "public.t", dir, stop, 1, 0, utils.RunError, 1},
		{"no table", "", "", errors.New("cannot read the diff file"), 0, 0, utils.RunError, 1},
	}
	for _, tt := range tests {
		task := &summaryTask{dir: tt.dir}
		s := utils.NewRunSummary("table-diff", tt.target)
		tableFacts(task)(s, tt.err)
		s.Settle(tt.err)
		if s.Counts.Compared != tt.compared || s.Counts.Failed != tt.failed || task.added != tt.compared {
			t.Errorf("%s: counts = %+v, added %d times, want compared %d and failed %d",
				tt.name, s.Counts, task.added, tt.compared, tt.failed)
		}
		if tt.dir != "" && (len(s.Results) != 1 || s.Results[0] != tt.dir) {
			t.Errorf("%s: results = %v, want [%s]", tt.name, s.Results, tt.dir)
		}
		if s.Status != tt.status || s.ExitCode != tt.code {
			t.Errorf("%s: status %s with exit code %d, want %s with %d",
				tt.name, s.Status, s.ExitCode, tt.status, tt.code)
		}
		if tt.err != nil && len(s.Failures) != 1 {
			t.Errorf("%s: failures = %+v, want one", tt.name, s.Failures)
		}
	}
}
