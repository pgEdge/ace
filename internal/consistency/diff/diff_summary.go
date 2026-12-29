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

	"github.com/pgedge/ace/db/queries"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/logger"
)

// MissingTableInfo records a table that was not found on every node. Table is
// name in the form for the report, with quotes where the name needs them.
type MissingTableInfo struct {
	name        queries.QualifiedName
	Table       string   `json:"table"`        // schema-qualified table name
	PresentOn   []string `json:"present_on"`   // node names where the table exists
	MissingFrom []string `json:"missing_from"` // node names where the table does not exist
}

// FailedTableInfo records a table whose diff failed along with the reason.
type FailedTableInfo struct {
	Table string // schema-qualified table name
	Err   error  // the error that caused the failure
}

// DiffSummary collects the outcomes of the tables during a run that compares
// many tables and prints a human-readable summary at the end.
type DiffSummary struct {
	MatchedTables  []string
	DifferedTables []string
	FailedTables   []FailedTableInfo
	MissingTables  []MissingTableInfo
	SkippedTables  []string
	// UnreadableTables are the SkippedTables entries of the tables that the
	// user cannot read, each with its error.
	UnreadableTables []FailedTableInfo
	// IncompleteTables are the compared tables whose comparison did not use
	// all the data it needs, each with the reason.
	IncompleteTables []FailedTableInfo
	// ResultDirs are the result directories of the tables that differ, and
	// RowsDifferent the number of differing rows of all tables.
	ResultDirs    []string
	RowsDifferent int64
	// rowsChecked is the number of rows that the comparisons read.
	rowsChecked int64
}

// SkipIfUnreadable records table as skipped when err says the user cannot
// read it, and reports whether it did. The list of tables comes from the
// catalogs, which also show tables the user cannot read.
func (s *DiffSummary) SkipIfUnreadable(table string, err error, quiet bool) bool {
	var privErr *NoSelectPrivilegeError
	if !errors.As(err, &privErr) {
		return false
	}
	if !quiet {
		logger.Info("Skipping table %s: %v", table, err)
	}
	s.SkippedTables = append(s.SkippedTables,
		fmt.Sprintf("%s (no SELECT privilege on %s)", table, privErr.Node))
	s.UnreadableTables = append(s.UnreadableTables, FailedTableInfo{Table: table, Err: err})
	return true
}

// AddCompared records table as compared by td, as matched or as differed.
func (s *DiffSummary) AddCompared(table string, td *TableDiffTask) {
	if td.DiffResult.Summary.DiffPairs() == 0 {
		s.MatchedTables = append(s.MatchedTables, table)
	} else {
		s.DifferedTables = append(s.DifferedTables, table)
	}
	if td.DiffResultDir != "" {
		s.ResultDirs = append(s.ResultDirs, td.DiffResultDir)
	}
	s.rowsChecked += td.DiffResult.Summary.TotalRowsChecked
	for _, n := range td.DiffResult.Summary.DiffRowsCount {
		s.RowsDifferent += int64(n)
	}
}

// FillRunSummary records the outcome of the tables in r. A table that failed
// or that the user cannot read is a failure of r, and so is an incomplete
// comparison, although its table counts as compared.
func (s *DiffSummary) FillRunSummary(r *utils.RunSummary) {
	r.Counts.Compared = len(s.MatchedTables) + len(s.DifferedTables)
	r.Counts.Identical = len(s.MatchedTables)
	r.Counts.Different = len(s.DifferedTables)
	r.Counts.Missing = len(s.MissingTables)
	r.Counts.Failed = len(s.FailedTables) + len(s.UnreadableTables)
	for _, ft := range s.FailedTables {
		r.AddFailure(ft.Table, ft.Err)
	}
	for _, ft := range s.UnreadableTables {
		r.AddFailure(ft.Table, ft.Err)
	}
	for _, ft := range s.IncompleteTables {
		r.AddFailure(ft.Table, ft.Err)
	}
	r.Results = append(r.Results, s.ResultDirs...)
	r.AddRows(s.RowsDifferent)
}

// taskContext returns the outcome of the tables for the record of the task.
// total is the number of tables that the run had to compare.
func (s *DiffSummary) taskContext(total int) map[string]any {
	ctx := map[string]any{
		"tables_total":   total,
		"tables_diffed":  len(s.MatchedTables) + len(s.DifferedTables),
		"tables_failed":  len(s.FailedTables),
		"tables_skipped": len(s.SkippedTables),
		"tables_missing": len(s.MissingTables),
	}
	if len(s.ResultDirs) > 0 {
		ctx["diff_result_dirs"] = s.ResultDirs
	}
	if len(s.FailedTables) > 0 {
		names := make([]string, len(s.FailedTables))
		for i, ft := range s.FailedTables {
			names[i] = ft.Table
		}
		ctx["failed_tables"] = names
	}
	return ctx
}

// PrintAndFinalize logs the summary. It returns a utils.IncompleteError if
// some tables failed or were not compared completely, or if it compared no
// table and skipped some tables that the user cannot read. The error reports
// the result to the task store; the exit code of the command comes from the
// facts of the run. The label identifies the scope (e.g. "schema public" or
// "repset default").
func (s *DiffSummary) PrintAndFinalize(commandName, label string) error {
	total := len(s.MatchedTables) + len(s.DifferedTables) + len(s.FailedTables) +
		len(s.SkippedTables) + len(s.MissingTables)
	logger.Info("%s summary: %d table(s) in %s", commandName, total, label)
	if len(s.MatchedTables) > 0 {
		logger.Info("  %d table(s) are identical:", len(s.MatchedTables))
		for _, t := range s.MatchedTables {
			logger.Info("    - %s", t)
		}
	}
	if len(s.SkippedTables) > 0 {
		logger.Info("  %d table(s) were skipped:", len(s.SkippedTables))
		for _, t := range s.SkippedTables {
			logger.Info("    - %s", t)
		}
	}
	if len(s.DifferedTables) > 0 {
		logger.Warn("  %d table(s) have differences:", len(s.DifferedTables))
		for _, t := range s.DifferedTables {
			logger.Warn("    - %s", t)
		}
	}
	if len(s.MissingTables) > 0 {
		logger.Warn("  %d table(s) not present on all nodes:", len(s.MissingTables))
		for _, mt := range s.MissingTables {
			logger.Warn("    - %s found on [%s] but missing from [%s]",
				mt.Table,
				strings.Join(mt.PresentOn, ", "),
				strings.Join(mt.MissingFrom, ", "))
		}
	}
	if len(s.FailedTables) > 0 {
		logger.Error("  %d table(s) encountered errors and could not be compared:", len(s.FailedTables))
		var names []string
		for _, ft := range s.FailedTables {
			logger.Error("    - %s: %v", ft.Table, ft.Err)
			names = append(names, ft.Table)
		}
		return &utils.IncompleteError{
			Err: fmt.Errorf("%d table(s) failed during %s: %v", len(s.FailedTables), commandName, names),
		}
	}
	if len(s.IncompleteTables) > 0 {
		var names []string
		for _, ft := range s.IncompleteTables {
			names = append(names, ft.Table)
		}
		return &utils.IncompleteError{
			Err: fmt.Errorf("the comparison of %d table(s) during %s is not complete: %v", len(names), commandName, names),
		}
	}
	// Skipping what the user cannot read must not turn a run that
	// compared nothing into a success.
	if len(s.UnreadableTables) > 0 && len(s.MatchedTables)+len(s.DifferedTables) == 0 {
		return &utils.IncompleteError{
			Err: fmt.Errorf("%s compared no tables in %s: the user cannot read any of them", commandName, label),
		}
	}

	return nil
}
