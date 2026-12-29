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
	"slices"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/db/queries"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/logger"
	"github.com/pgedge/ace/pkg/taskstore"
)

type RepsetDiffCmd struct {
	TableSetCommand

	RepsetName string
}

// NewRepsetDiffTask returns a task that compares the tables of one replication
// set, with a new task ID and the default options.
func NewRepsetDiffTask() *RepsetDiffCmd {
	return &RepsetDiffCmd{TableSetCommand: newTableSetCommand(taskstore.TaskTypeRepsetDiff)}
}

// RunChecks finds the tables of the replication set to compare and the tables
// that some nodes do not have. Every selected node must be available and must
// have Spock, but the set itself can be on a part of the nodes: in a
// uni-directional setup only the publisher may have it.
func (c *RepsetDiffCmd) RunChecks(skipValidation bool) error {
	if !skipValidation {
		if err := c.Validate(); err != nil {
			return err
		}
	}

	if err := c.parseSkipList(); err != nil {
		return err
	}

	if err := utils.ReadClusterInfo(c); err != nil {
		return err
	}
	if len(c.ClusterNodes) == 0 {
		return fmt.Errorf("no nodes found in cluster config")
	}

	// A replication set can have tables of any schema, so an entry of the
	// skip list without a schema names no table.
	var skip []queries.QualifiedName
	for _, entry := range c.skipTablesList {
		if schemaName, table, qualified := strings.Cut(entry, "."); qualified {
			skip = append(skip, queries.QualifiedName{Schema: schemaName, Name: table})
		}
	}
	found, err := c.findTables(c.tablesOnNode, skip, true)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("repset %s not found on any selected node, or it has no tables", c.RepsetName)
	}
	return nil
}

// tablesOnNode returns the trees of the tables of the replication set on one
// node, and false if the node does not have the set.
func (c *RepsetDiffCmd) tablesOnNode(pool *pgxpool.Pool, node string) ([]*queries.RelationTree, bool, error) {
	spockInstalled, err := queries.CheckSpockInstalled(c.Ctx, pool)
	if err != nil {
		return nil, false, fmt.Errorf("failed to check for spock extension on node %s: %w", node, err)
	}
	if !spockInstalled {
		return nil, false, fmt.Errorf("repset-diff requires the spock extension, which is not installed on node %s", node)
	}

	repsetExists, err := queries.CheckRepSetExists(c.Ctx, pool, c.RepsetName)
	if err != nil {
		return nil, false, fmt.Errorf("could not check if repset exists on node %s: %w", node, err)
	}
	if !repsetExists {
		logger.Warn("repset %s not found on node %s, skipping for table discovery", c.RepsetName, node)
		return nil, false, nil
	}

	tables, err := queries.GetTablesInRepSet(c.Ctx, pool, c.RepsetName)
	if err != nil {
		return nil, false, fmt.Errorf("could not get tables in repset on node %s: %w", node, err)
	}
	trees, err := queries.GetRelationTrees(c.Ctx, pool, tables)
	if err != nil {
		return nil, false, fmt.Errorf("could not read the tables of repset %s on node %s: %w", c.RepsetName, node, err)
	}
	for i, tree := range trees {
		if tree == nil {
			logger.Warn("Table %s is in repset %s on node %s but was not found in the catalog", tables[i], c.RepsetName, node)
		}
	}
	return slices.DeleteFunc(trees, func(t *queries.RelationTree) bool { return t == nil }), true, nil
}

// Validate checks the options with the active configuration.
func (c *RepsetDiffCmd) Validate() error { return c.CheckOptions(config.Get()) }

// CheckOptions checks the common options, the name of the replication set, the
// node names and the options of the table-diff of each table with the
// configuration cfg. It does not read a file or connect to a node.
func (c *RepsetDiffCmd) CheckOptions(cfg *config.Config) error {
	if err := c.checkOptions(cfg); err != nil {
		return err
	}
	if c.RepsetName == "" {
		return fmt.Errorf("repset name is required")
	}
	if err := c.parseNodes("repset-diff"); err != nil {
		return err
	}
	// The tables of a set can be in different schemas, which only the nodes know.
	return c.checkTableDiff(cfg, "any")
}

// ExecuteTask runs a table-diff for each table of the replication set,
// prints a summary and records the task in the task store. It does not start
// the next table after the context of the task is done, and then returns the
// cause of the stop.
func (task *RepsetDiffCmd) ExecuteTask() error {
	start := taskstore.Record{
		RepsetName: task.RepsetName,
		TaskContext: map[string]any{
			"repset":       task.RepsetName,
			"tables_total": len(task.tableList),
			"skip_tables":  task.SkipTables,
			"skip_file":    task.SkipFile,
			"table_filter": task.TableFilter,
		},
	}
	return taskstore.RunTask("repset-diff", &task.Task, &task.StoreOptions, start, func() (taskstore.Record, error) {
		summary, err := task.diffTables("Repset diff", "repset "+task.RepsetName, task.newTableDiff)
		return taskstore.Record{TaskContext: summary.taskContext(len(task.tableList))}, err
	})
}

// CloneForSchedule returns a new task with the options of task, for one run
// of a schedule.
func (task *RepsetDiffCmd) CloneForSchedule(ctx context.Context) *RepsetDiffCmd {
	clone := NewRepsetDiffTask()
	clone.inherit(ctx, &task.TableSetCommand)
	clone.RepsetName = task.RepsetName
	return clone
}
