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
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/db/queries"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/taskstore"
)

// TableDiffCmd is the table-diff command. The user names one table, and the
// command compares the tables of its tree that store rows: the partitions of a
// partitioned table, or an inheritance parent and its descendants.
//
// For an ordinary table, the command is the TableDiffTask of this table, with
// the task ID, the record and the result of the command.
type TableDiffCmd struct {
	TableSetCommand
	TableDiffOptions

	QualifiedTableName string

	// named is the comparison of the rows of the named table. The run uses
	// it only when tree is false.
	named *TableDiffTask
	// tree is true when the rows of the named table are not only in the
	// table itself, so that the run compares the tables of tableList.
	tree bool
}

// NewTableDiffCmd returns a command that compares one table, with a new task
// ID and the default options.
func NewTableDiffCmd() *TableDiffCmd {
	return &TableDiffCmd{TableSetCommand: newTableSetCommand(taskstore.TaskTypeTableDiff)}
}

// newTableDiff returns the table-diff of one table with the options of c.
// table is the full name of the table.
func (c *TableDiffCmd) newTableDiff(table string) *TableDiffTask {
	task := c.TableSetCommand.newTableDiff(table)
	task.TableDiffOptions = c.TableDiffOptions
	return task
}

// CheckOptions checks the options and the name of the table with the
// configuration cfg. It does not read a file or connect to a node.
func (c *TableDiffCmd) CheckOptions(cfg *config.Config) error {
	return c.newTableDiff(c.QualifiedTableName).CheckOptions(cfg)
}

// Validate checks the options with the active configuration and loads the
// cluster information.
func (c *TableDiffCmd) Validate() error {
	named := c.newTableDiff(c.QualifiedTableName)
	named.Task = c.Task
	if err := named.Validate(); err != nil {
		return err
	}
	c.named = named
	c.Database, c.NodeList, c.ClusterNodes = named.Database, named.NodeList, named.ClusterNodes
	return nil
}

// RunChecks finds the tables to compare. For an ordinary table it also checks
// that the table can be compared; the tables of a tree are checked one by one
// when the run comes to them. Every selected node must have the named table.
func (c *TableDiffCmd) RunChecks(skipValidation bool) error {
	if !skipValidation {
		if err := c.Validate(); err != nil {
			return err
		}
	}

	table := queries.QualifiedName{Schema: c.named.Schema, Name: c.named.Table}
	found, err := c.findTables(func(pool *pgxpool.Pool, node string) ([]*queries.RelationTree, bool, error) {
		tree, err := c.named.readTree(pool, node)
		if err != nil {
			return nil, false, err
		}
		return []*queries.RelationTree{tree}, true, nil
	}, nil, true)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("table %s has no partitions that store rows", c.QualifiedTableName)
	}
	c.tree = len(c.missingTables) > 0 || len(c.tableList) != 1 || c.tableList[0] != table
	if c.tree {
		return nil
	}
	return c.named.RunChecks(true)
}

// ExecuteTask compares the tables and records the task in the task store. With
// more than one table it prints a summary, and does not start the next table
// after the context of the task is done.
func (c *TableDiffCmd) ExecuteTask() error {
	if !c.tree {
		c.named.Ctx = c.Ctx
		err := c.compareRows(c.named)
		c.Task = c.named.Task
		return err
	}

	start := taskstore.Record{
		SchemaName: c.named.Schema,
		TableName:  c.named.Table,
		TaskContext: map[string]any{
			"qualified_table": c.QualifiedTableName,
			"mode":            c.named.Mode,
			"nodes":           c.Nodes,
			"tables_total":    len(c.tableList),
			"table_filter":    c.TableFilter,
		},
	}
	return taskstore.RunTask("table-diff", &c.Task, &c.StoreOptions, start, func() (taskstore.Record, error) {
		summary, err := c.diffTables("Table diff", "table "+c.QualifiedTableName, c.newTableDiff)
		return taskstore.Record{TaskContext: summary.taskContext(len(c.tableList))}, err
	})
}

// CloneForSchedule returns a new command with the options of c, for one run of
// a schedule.
func (c *TableDiffCmd) CloneForSchedule(ctx context.Context) *TableDiffCmd {
	clone := NewTableDiffCmd()
	clone.inherit(ctx, &c.TableSetCommand)
	clone.TableDiffOptions = c.TableDiffOptions
	clone.QualifiedTableName = c.QualifiedTableName
	return clone
}

// ComparesTree reports whether the run compares the tables of a tree. Such a
// run gives its facts to RunSummary itself.
func (c *TableDiffCmd) ComparesTree() bool { return c.tree }

// ResultBase returns the base name of the result of the last run of an
// ordinary table, or "" if there is none.
func (c *TableDiffCmd) ResultBase() string {
	if c.named == nil {
		return ""
	}
	return c.named.ResultBase()
}

// ResultDir returns the result directory that the last run of an ordinary
// table published, or "" if there is none.
func (c *TableDiffCmd) ResultDir() string {
	if c.named == nil {
		return ""
	}
	return c.named.ResultDir()
}

// AddToSummary records an ordinary table in s as a compared table.
func (c *TableDiffCmd) AddToSummary(s *utils.RunSummary) {
	c.named.AddToSummary(s)
}
