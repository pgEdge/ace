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
	"fmt"
	"os"
	"strings"

	"github.com/pgedge/ace/db/queries"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/logger"
)

// TableSetOptions are the options of the commands that compare many tables.
type TableSetOptions struct {
	// SkipTables is a list of tables with commas between them, and SkipFile
	// is a file with one table on each line. The run skips the tables of
	// both.
	SkipTables string `json:"skip_tables"`
	SkipFile   string `json:"skip_file"`
}

// TableSetCommand is the common part of the commands that compare many
// tables: the tables to skip, the tables that the checks found, and the loop
// that compares them one after another.
type TableSetCommand struct {
	DiffCommand
	TableSetOptions

	// RunSummary, when it is set, gets the outcome of each object of the
	// run.
	RunSummary *utils.RunSummary
	// UseBlockLists lets the run compare a table by its block list of
	// blockmap, if it has one. Otherwise the run reads the whole table.
	UseBlockLists bool

	// skipTablesList has the entries of SkipTables and SkipFile.
	skipTablesList []string
	// tableList has the tables that all nodes have, and missingTables the
	// tables that only some of them have. skip has the tables of the list
	// that the run leaves out.
	tableList     []queries.QualifiedName
	missingTables []MissingTableInfo
	skip          map[queries.QualifiedName]bool
}

// newTableSetCommand returns a command of the given task type with a new task
// ID and the default options. It skips no table.
func newTableSetCommand(taskType string) TableSetCommand {
	return TableSetCommand{DiffCommand: newDiffCommand(taskType)}
}

// TableSet returns the common part of the command that embeds c.
func (c *TableSetCommand) TableSet() *TableSetCommand { return c }

// inherit takes the options of parent, for one run of a schedule. It leaves
// UseBlockLists out: a scheduled run reads the whole tables.
func (c *TableSetCommand) inherit(ctx context.Context, parent *TableSetCommand) {
	c.DiffCommand.inherit(ctx, &parent.DiffCommand)
	c.TableSetOptions = parent.TableSetOptions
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

// newTableDiff returns the table-diff of one table with the options and the
// selected nodes of c. table is the full name of the table.
func (c *TableSetCommand) newTableDiff(table string) *TableDiffTask {
	task := NewTableDiffTask()
	task.inherit(c.Ctx, &c.DiffCommand)
	task.ClusterNodes = c.ClusterNodes
	task.QualifiedTableName = table
	return task
}

// compareRows compares the rows of the table of task, which passed its checks.
func (c *TableSetCommand) compareRows(task *TableDiffTask) error {
	if c.UseBlockLists {
		return compareWithBlockLists(task)
	}
	return task.ExecuteTask()
}

// diffTable runs all steps of task on the nodes that the command selected. It
// does not read the cluster configuration again, so every table of the run is
// compared on the same nodes.
func (c *TableSetCommand) diffTable(task *TableDiffTask) error {
	if err := task.CheckOptions(config.Get()); err != nil {
		return err
	}
	if err := task.RunChecks(true); err != nil {
		return err
	}
	return c.compareRows(task)
}

// checkTableDiff checks with the configuration cfg that the table-diff of a
// table in schema accepts the options of c. The names of the tables are not
// known before the run connects to the nodes, so the check uses a name that
// stands for any table.
func (c *TableSetCommand) checkTableDiff(cfg *config.Config, schema string) error {
	return c.newTableDiff(schema + ".table").CheckOptions(cfg)
}

// diffTables runs a table-diff for each table of tableList, prints a summary
// and returns the outcome of the tables. newTask returns the table-diff of the
// table with the given full name. title names the command and target the set of
// tables in the summary.
func (c *TableSetCommand) diffTables(title, target string, newTask func(table string) *TableDiffTask) (DiffSummary, error) {
	var skippedTables []string
	var summary DiffSummary
	filtered := false

	for _, name := range c.tableList {
		// When the context of the command is done, for example after a
		// signal, stop the whole command, not only the current table.
		if stopCause(c.Ctx) != nil {
			break
		}

		table := name.String()
		if c.skip[name] {
			if !c.QuietMode {
				logger.Info("Skipping table: %s", table)
			}
			skippedTables = append(skippedTables, table)
			continue
		}
		if !c.QuietMode {
			logger.Info("Diffing table: %s", table)
		}

		task := newTask(table)
		// The rows that a filter selects can be in a part of the tables only,
		// so a filter with no rows in one table is not an error of this table.
		task.FilterMayBeEmpty = true
		// The comparison by block lists puts its own filter into the task, so
		// the filter of the user is checked before it.
		filtered = task.hasRowFilter()
		err := c.diffTable(task)
		// A table can be compared without some of the data it needs. The
		// comparison then has a result, but it is not complete.
		incomplete := err != nil && utils.ExitCodeOf(err) == utils.ExitIncomplete
		if err != nil && !incomplete {
			if summary.SkipIfUnreadable(table, err, c.QuietMode) {
				continue
			}
			logger.Warn("table-diff of %s failed: %v", table, err)
			summary.FailedTables = append(summary.FailedTables, FailedTableInfo{Table: table, Err: err})
			continue
		}
		summary.AddCompared(table, task)
		if incomplete {
			logger.Warn("table-diff of %s: %v", table, err)
			summary.IncompleteTables = append(summary.IncompleteTables, FailedTableInfo{Table: table, Err: err})
		}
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
	// The rows that the filter selects can be in a table that the run did not
	// compare, so nothing is known about the filter when there is one.
	allCompared := len(summary.MissingTables) == 0 && len(summary.UnreadableTables) == 0
	if summaryErr == nil && filtered && allCompared && len(summary.MatchedTables) > 0 && summary.rowsChecked+summary.RowsDifferent == 0 {
		return summary, fmt.Errorf("table filter produced no rows in %s", target)
	}
	return summary, summaryErr
}
