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
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/logger"
)

// TableSetCommand is the common part of the commands that compare many
// tables: the tables to skip, the tables that the checks found, and the loop
// that compares them one after another.
type TableSetCommand struct {
	DiffCommand

	// SkipTables is a list of tables with commas between them, and SkipFile
	// is a file with one table on each line. The run skips the tables of
	// both.
	SkipTables string
	SkipFile   string
	// RunSummary, when it is set, gets the outcome of each object of the
	// run.
	RunSummary *utils.RunSummary

	skipTablesList []string
	// tableList has the tables that all nodes have, and missingTables the
	// tables that only some of them have.
	tableList     []string
	missingTables []MissingTableInfo
}

// newTableSetCommand returns a command of the given task type with a new task
// ID and the default options. It skips no table.
func newTableSetCommand(taskType string) TableSetCommand {
	return TableSetCommand{DiffCommand: newDiffCommand(taskType)}
}

// inherit takes the options of parent, for one run of a schedule.
func (c *TableSetCommand) inherit(ctx context.Context, parent *TableSetCommand) {
	c.DiffCommand.inherit(ctx, &parent.DiffCommand)
	c.SkipTables = parent.SkipTables
	c.SkipFile = parent.SkipFile
}

// parseSkipList reads the tables of SkipTables and SkipFile, as the user
// wrote them.
func (c *TableSetCommand) parseSkipList() error {
	raw := strings.Split(c.SkipTables, ",")
	if c.SkipFile != "" {
		file, err := os.Open(c.SkipFile)
		if err != nil {
			return fmt.Errorf("could not open skip file: %w", err)
		}
		defer file.Close()
		scanner := bufio.NewScanner(file)
		for scanner.Scan() {
			raw = append(raw, scanner.Text())
		}
		if err := scanner.Err(); err != nil {
			return fmt.Errorf("error reading skip file: %w", err)
		}
	}

	c.skipTablesList = nil
	for _, entry := range raw {
		if entry = strings.TrimSpace(entry); entry != "" {
			c.skipTablesList = append(c.skipTablesList, entry)
		}
	}
	return nil
}

// skipsTable reports whether the user asked to skip the table name. The name
// has the same form as the names of tableList.
func (c *TableSetCommand) skipsTable(name string) bool {
	return slices.Contains(c.skipTablesList, name)
}

// diffTables runs a table-diff for each table of tableList, prints a summary
// and returns the outcome of the tables. prefix makes a full table name from
// a name of the list. title names the command and target the set of tables in
// the summary.
func (c *TableSetCommand) diffTables(title, target, prefix string) (DiffSummary, error) {
	var skippedTables []string
	var summary DiffSummary

	for _, name := range c.tableList {
		// When the context of the command is done, for example after a
		// signal, stop the whole command, not only the current table.
		if stopCause(c.Ctx) != nil {
			break
		}

		table := prefix + name
		if c.skipsTable(name) {
			if !c.QuietMode {
				logger.Info("Skipping table: %s", table)
			}
			skippedTables = append(skippedTables, table)
			continue
		}
		if !c.QuietMode {
			logger.Info("Diffing table: %s", table)
		}

		task := NewTableDiffTask()
		task.inherit(c.Ctx, &c.DiffCommand)
		task.QualifiedTableName = table
		if err := Run(task); err != nil {
			// The report of a table has only the reason, not the step.
			err = errors.Unwrap(err)
			if summary.SkipIfUnreadable(table, err, c.QuietMode) {
				continue
			}
			logger.Warn("table-diff of %s failed: %v", table, err)
			summary.FailedTables = append(summary.FailedTables, FailedTableInfo{Table: table, Err: err})
			continue
		}
		summary.AddCompared(table, task)
	}

	summary.SkippedTables = append(skippedTables, summary.SkippedTables...)
	summary.MissingTables = c.missingTables
	if c.RunSummary != nil {
		summary.FillRunSummary(c.RunSummary)
	}
	summaryErr := summary.PrintAndFinalize(title, target)
	if cause := stopCause(c.Ctx); cause != nil {
		return summary, fmt.Errorf("%s stopped before all tables were compared: %w", strings.ToLower(title), cause)
	}
	return summary, summaryErr
}
