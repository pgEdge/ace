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
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// The status of a diff run in its summary, with its exit codes: RunIdentical
// with 0, RunDifferences with ExitDifferences (or a rank code of schema-diff
// --compare=structure), RunPartial with ExitIncomplete, and RunError with 1
// or another error code.
const (
	RunIdentical   = "identical"
	RunDifferences = "differences"
	RunPartial     = "partial"
	RunError       = "error"
)

// RunSummarySuffix ends the name of the summary file of a run. The rest of
// the name is the base name of the result of the run.
const RunSummarySuffix = ".summary.json"

// RunCounts counts the objects of a diff run. An object is what the command
// compares: a table, a schema object or a pair of nodes. Compared objects
// are Identical or Different. Failed objects could not be compared. Missing
// objects do not exist on every node; they are a difference.
type RunCounts struct {
	Compared  int `json:"compared"`
	Identical int `json:"identical"`
	Different int `json:"different"`
	Failed    int `json:"failed"`
	Missing   int `json:"missing"`
}

// RunFailure is one problem that prevented a complete verdict of a run: an
// object that could not be compared, or the error that stopped the run.
// SQLState is the SQLSTATE of the PostgreSQL error, when there is one.
type RunFailure struct {
	Object   string `json:"object"`
	SQLState string `json:"sqlstate,omitempty"`
	Message  string `json:"message"`
}

// RunSummary is the result of one diff run in a form for programs. It has
// the same fields for every diff command. RowsDifferent is set only by the
// commands that compare rows. Results lists the paths of the results that the
// run wrote: result directories, or report files of the commands that have
// no result directory.
type RunSummary struct {
	Command       string       `json:"command"`
	Target        string       `json:"target"`
	Status        string       `json:"status"`
	ExitCode      int          `json:"exit_code"`
	Counts        RunCounts    `json:"counts"`
	RowsDifferent *int64       `json:"rows_different,omitempty"`
	Results       []string     `json:"results,omitempty"`
	Failures      []RunFailure `json:"failures"`

	// Rank is the exit code of a schema-diff --compare=structure run that
	// found differences, and 0 for other runs.
	Rank int `json:"-"`

	// Verdict is true when the run completed a comparison, even one that
	// found no object to count, for example a comparison of schemas that
	// have no objects on any node. A compared or missing object gives a
	// verdict without it.
	Verdict bool `json:"-"`

	// resultErr is the error that the command reports, once the outcome is
	// decided.
	resultErr error
}

// NewRunSummary returns an empty summary of a run of command on target, for
// example a table, a schema or a replication set.
func NewRunSummary(command, target string) *RunSummary {
	return &RunSummary{Command: command, Target: target, Failures: []RunFailure{}}
}

// AddRows adds n to the number of differing rows.
func (s *RunSummary) AddRows(n int64) {
	if s.RowsDifferent == nil {
		s.RowsDifferent = new(int64)
	}
	*s.RowsDifferent += n
}

// AddTable records a compared table. dir is the result directory of its
// diff, or "" if the table has no differences, and rowsByPair the number of
// differing rows of each node pair.
func (s *RunSummary) AddTable(dir string, rowsByPair map[string]int) {
	s.Counts.Compared++
	if dir == "" {
		s.Counts.Identical++
	} else {
		s.Counts.Different++
		s.Results = append(s.Results, dir)
	}
	var rows int64
	for _, n := range rowsByPair {
		rows += int64(n)
	}
	s.AddRows(rows)
}

// AddFailure records that object could not be compared because of err.
func (s *RunSummary) AddFailure(object string, err error) {
	s.Failures = append(s.Failures, NewRunFailure(object, err))
}

// NewRunFailure returns the failure of object with err. It takes the
// SQLSTATE from the first PostgreSQL error that err wraps.
func NewRunFailure(object string, err error) RunFailure {
	f := RunFailure{Object: object, Message: err.Error()}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		f.SQLState = pgErr.Code
	}
	return f
}

// Outcome is the one decision about a diff run: its status, its exit code,
// and the error that the command reports. Err is nil for a run that has
// nothing to report beyond its exit code.
type Outcome struct {
	Status   string
	ExitCode int
	Err      error
}

// Decide returns the outcome of the run with the facts in s that ended with
// runErr. It changes nothing in s.
//
// An error that reports a result carries the exit code ExitIncomplete or the
// rank of the run; for such an error, and for no error, the facts decide. An
// error with the exit code ExitIncomplete counts as a failure when the run
// recorded none.
//
//   - Failures and no verdict: RunError with the exit code 1. The run has
//     a verdict when Verdict is true or some object was compared or
//     missing.
//   - Failures and a verdict on some objects: RunPartial with ExitIncomplete.
//   - A rank: RunDifferences with the rank as the exit code.
//   - A different or missing object: RunDifferences with ExitDifferences.
//   - Otherwise: RunIdentical with the exit code 0.
//
// Any other error stopped the run: RunError with the exit code of the error.
func Decide(s *RunSummary, runErr error) Outcome {
	if runErr != nil && !reportsResult(s, runErr) {
		return Outcome{Status: RunError, ExitCode: ExitCodeOf(runErr), Err: runErr}
	}
	failures := len(s.Failures)
	if failures == 0 && ExitCodeOf(runErr) == ExitIncomplete {
		failures = 1
	}
	verdict := s.Verdict || s.Counts.Compared+s.Counts.Missing > 0
	switch {
	case failures > 0 && !verdict:
		return Outcome{Status: RunError, ExitCode: 1, Err: errorOr(runErr,
			"the diff has no verdict: %d failure(s), see the run summary", failures)}
	case failures > 0:
		return Outcome{Status: RunPartial, ExitCode: ExitIncomplete, Err: errorOr(runErr,
			"the diff is incomplete: %d object(s) could not be compared", failures)}
	case s.Rank != 0:
		return Outcome{Status: RunDifferences, ExitCode: s.Rank, Err: runErr}
	case s.Counts.Different > 0 || s.Counts.Missing > 0:
		return Outcome{Status: RunDifferences, ExitCode: ExitDifferences}
	}
	return Outcome{Status: RunIdentical}
}

// reportsResult reports whether err only reports the result that the facts
// in s already hold: its exit code is ExitIncomplete or the rank of s.
func reportsResult(s *RunSummary, err error) bool {
	code := ExitCodeOf(err)
	return code == ExitIncomplete || (s.Rank != 0 && code == s.Rank)
}

// errorOr returns err, or a new error with the format and args when err is
// nil.
func errorOr(err error, format string, args ...any) error {
	if err != nil {
		return err
	}
	return fmt.Errorf(format, args...)
}

// Settle decides the outcome of the run that ended with err and sets the
// status and the exit code of the summary from it. An error that stopped
// the run becomes a failure of the target. An error with the exit code
// ExitIncomplete becomes one only when the run recorded no failure of its
// own.
func (s *RunSummary) Settle(err error) {
	switch {
	case err == nil:
	case !reportsResult(s, err):
		s.AddFailure(s.Target, err)
	case ExitCodeOf(err) == ExitIncomplete && len(s.Failures) == 0:
		s.AddFailure(s.Target, err)
	}
	o := Decide(s, err)
	s.Status, s.ExitCode, s.resultErr = o.Status, o.ExitCode, o.Err
}

// Result returns the error that the command ends with, once the outcome is
// decided: nil for the exit code 0, and otherwise an ExitCodeError with the
// exit code of the summary. It wraps no error when the run has nothing to
// report beyond its exit code, so that nothing is logged for it.
func (s *RunSummary) Result() error {
	if s.ExitCode == 0 {
		return nil
	}
	return &ExitCodeError{Code: s.ExitCode, Err: s.resultErr}
}

// SummaryBase returns the base name of the summary of a run of command on
// target that starts at now, for a run that has no result base of its own.
func SummaryBase(command, target string, now time.Time) string {
	name := command + "_" + target
	if target == "" {
		name = command
	}
	return fmt.Sprintf("%s-%s", unsafeDirChars.ReplaceAllString(name, "_"), now.Format("20060102150405"))
}

// Write writes the summary as JSON next to the result of the run and
// returns its path. The name of the file is a base name and
// RunSummarySuffix. The base name is base when it is free, and otherwise
// base with a number at the end, as for a result directory. A base name is
// free when no summary, result directory or JSON report has it, except a
// result of this run. The file is written in full under a temporary name
// first, so a reader never sees a part of it, and an existing summary is
// never replaced.
func (s *RunSummary) Write(base string) (string, error) {
	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return "", fmt.Errorf("encode the run summary: %w", err)
	}
	f, err := os.CreateTemp(filepath.Dir(base), filepath.Base(base)+RunSummarySuffix+".tmp-*")
	if err != nil {
		return "", fmt.Errorf("write the run summary: %w", err)
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	_, err = f.Write(append(data, '\n'))
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Chmod(tmp, SecureFileMode)
	}
	if err != nil {
		return "", fmt.Errorf("write the run summary: %w", err)
	}

	name := base
	for i := 2; ; i++ {
		own := slices.Contains(s.Results, name) || slices.Contains(s.Results, name+".json")
		if own || (!pathExists(name) && !pathExists(name+".json")) {
			path := name + RunSummarySuffix
			// A link fails when the path exists, so two processes that
			// take the same free name at the same time do not replace each
			// other's summary.
			err := os.Link(tmp, path)
			if err == nil {
				return path, nil
			}
			if !errors.Is(err, fs.ErrExist) {
				return "", fmt.Errorf("write the run summary %s: %w", path, err)
			}
		}
		if i > 1000 {
			return "", fmt.Errorf("no free name for the run summary %s", base)
		}
		name = fmt.Sprintf("%s_%d", base, i)
	}
}
