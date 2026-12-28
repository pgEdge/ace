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
	"maps"
	"slices"
	"sort"
	"strconv"

	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/internal/infra/db"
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

func (c *RepsetDiffCmd) connOpts() auth.ConnectionOptions {
	return auth.ConnectionOptions{PoolSize: c.MaxConnections}
}

// RunChecks finds the tables of the replication set to compare and the tables
// that some nodes do not have. Every selected node must be available and must
// have Spock, but the set itself can be on a part of the nodes. A table that
// table-diff cannot compare on one node is left out on all of them.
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

	// Query repset tables from every selected node that has the repset and build
	// a union. In a uni-directional setup the repset may only exist on the
	// publisher, so every selected node is checked for the tables of the union.
	tablePresence := make(map[string]map[string]bool)
	relNames := make(map[string]queries.QualifiedName)
	// unsupported records relations refused by the pre-check on any node,
	// keyed by qualified name, with the node and reason. A relation that is
	// a plain heap table on one node but has a foreign child on another must
	// be left out everywhere, or table-diff fails the run on the second node.
	unsupported := make(map[string]string) // table -> {nodeName: true}
	var repsetNodeNames, clusterNodeNames []string

	for _, nodeInfo := range c.ClusterNodes {
		nodeName := nodeInfo["Name"].(string)
		clusterNodeNames = append(clusterNodeNames, nodeName)

		pool, err := auth.GetClusterNodeConnection(c.Ctx, c.nodeConnInfo(nodeInfo), c.connOpts())
		if err != nil {
			return fmt.Errorf("could not connect to node %s: %w", nodeName, err)
		}

		// Check if spock extension is installed
		spockInstalled, err := queries.CheckSpockInstalled(c.Ctx, pool)
		if err != nil {
			pool.Close()
			return fmt.Errorf("failed to check for spock extension on node %s: %w", nodeName, err)
		}
		if !spockInstalled {
			pool.Close()
			return fmt.Errorf("repset-diff requires the spock extension, which is not installed on node %s", nodeName)
		}

		repsetExists, err := queries.CheckRepSetExists(c.Ctx, pool, c.RepsetName)
		if err != nil {
			pool.Close()
			return fmt.Errorf("could not check if repset exists on node %s: %w", nodeName, err)
		}
		if !repsetExists {
			pool.Close()
			logger.Warn("repset %s not found on node %s, skipping for table discovery", c.RepsetName, nodeName)
			continue
		}
		repsetNodeNames = append(repsetNodeNames, nodeName)

		tables, err := queries.GetTablesInRepSet(c.Ctx, pool, c.RepsetName)
		if err != nil {
			pool.Close()
			return fmt.Errorf("could not get tables in repset on node %s: %w", nodeName, err)
		}

		for _, rel := range tables {
			t := rel.String()
			// Spock lets foreign tables into a set, directly or as partitions
			// of a partitioned table it adds. Skip whatever the table-diff
			// pre-check would refuse, so one such relation does not fail the
			// whole run.
			tree, terr := queries.GetRelationTree(c.Ctx, pool, rel.Schema, rel.Name)
			if terr != nil {
				pool.Close()
				return fmt.Errorf("could not read relation kind for %s on node %s: %w", t, nodeName, terr)
			}
			if tree == nil {
				logger.Warn("Table %s is in repset %s on node %s but was not found in the catalog", t, c.RepsetName, nodeName)
				continue
			}
			if reason := tree.UnsupportedReason(); reason != "" {
				logger.Info("Skipping %s in repset %s on node %s: %s", t, c.RepsetName, nodeName, reason)
				if _, seen := unsupported[t]; !seen {
					unsupported[t] = fmt.Sprintf("%s on node %s", reason, nodeName)
				}
				continue
			}
			if tablePresence[t] == nil {
				tablePresence[t] = make(map[string]bool)
			}
			tablePresence[t][nodeName] = true
			relNames[t] = rel
		}
		pool.Close()
	}

	if len(repsetNodeNames) == 0 {
		return fmt.Errorf("repset %s not found on any selected node", c.RepsetName)
	}

	// A relation refused on one node is dropped from the run entirely, even
	// where other nodes hold it as an ordinary table.
	for t, why := range unsupported {
		if _, present := tablePresence[t]; present {
			logger.Warn("Leaving %s out of the repset diff on every node: %s", t, why)
			delete(tablePresence, t)
		}
	}

	absentOn, err := c.findAbsentTables(tablePresence, relNames)
	if err != nil {
		return err
	}
	c.tableList, c.missingTables = splitRepsetTables(tablePresence, absentOn, repsetNodeNames, clusterNodeNames)

	if len(c.tableList) == 0 && len(c.missingTables) == 0 {
		return fmt.Errorf("no tables found in repset %s", c.RepsetName)
	}
	// A table named by --skip-tables or --skip-file is not an object of the
	// run, so it is not reported as missing either.
	c.missingTables = slices.DeleteFunc(c.missingTables, func(m MissingTableInfo) bool {
		return c.skipsTable(m.Table)
	})

	return nil
}

// nodeConnInfo returns the connection details of nodeInfo with the database
// credentials of the command.
func (c *RepsetDiffCmd) nodeConnInfo(nodeInfo map[string]any) map[string]any {
	info := make(map[string]any)
	maps.Copy(info, nodeInfo)
	utils.ApplyDatabaseCredentials(info, c.Database)
	if portVal, ok := info["Port"]; ok {
		if portFloat, isFloat := portVal.(float64); isFloat {
			info["Port"] = strconv.Itoa(int(portFloat))
		}
	}
	return info
}

// findAbsentTables returns, for each table of presence that some cluster
// nodes do not have, the set of those nodes. A node that has the table in
// its copy of the replication set has the table, so only the other nodes
// are checked.
func (c *RepsetDiffCmd) findAbsentTables(presence map[string]map[string]bool,
	rels map[string]queries.QualifiedName) (map[string]map[string]bool, error) {
	absentOn := make(map[string]map[string]bool)
	for _, nodeInfo := range c.ClusterNodes {
		nodeName := nodeInfo["Name"].(string)
		var toCheck []string
		for t, nodes := range presence {
			if !nodes[nodeName] {
				toCheck = append(toCheck, t)
			}
		}
		if len(toCheck) == 0 {
			continue
		}
		pool, err := auth.GetClusterNodeConnection(c.Ctx, c.nodeConnInfo(nodeInfo), c.connOpts())
		if err != nil {
			return nil, fmt.Errorf("could not connect to node %s: %w", nodeName, err)
		}
		for _, t := range toCheck {
			tree, err := queries.GetRelationTree(c.Ctx, pool, rels[t].Schema, rels[t].Name)
			if err != nil {
				pool.Close()
				return nil, fmt.Errorf("could not look up %s on node %s: %w", t, nodeName, err)
			}
			if tree == nil {
				if absentOn[t] == nil {
					absentOn[t] = make(map[string]bool)
				}
				absentOn[t][nodeName] = true
			}
		}
		pool.Close()
	}
	return absentOn, nil
}

// splitRepsetTables returns the sorted list of tables to compare and the
// sorted list of tables that are not found on every node. presence gives,
// for each table, the nodes that have it in the replication set, and
// absentOn the cluster nodes that do not have the table at all. A table
// that some cluster nodes do not have is missing from them and is not
// compared. A table that every node has is compared; when only some nodes
// have it in the set, it is also missing from the set on the other nodes.
func splitRepsetTables(presence, absentOn map[string]map[string]bool,
	repsetNodes, clusterNodes []string) ([]string, []MissingTableInfo) {
	var tables []string
	var missing []MissingTableInfo
	for table, inSet := range presence {
		has, nodes := inSet, repsetNodes
		if absent := absentOn[table]; len(absent) > 0 {
			has, nodes = make(map[string]bool), clusterNodes
			for _, n := range clusterNodes {
				has[n] = !absent[n]
			}
		} else {
			tables = append(tables, table)
			if len(inSet) == len(repsetNodes) {
				continue
			}
		}
		var presentOn, missingFrom []string
		for _, n := range nodes {
			if has[n] {
				presentOn = append(presentOn, n)
			} else {
				missingFrom = append(missingFrom, n)
			}
		}
		missing = append(missing, MissingTableInfo{
			Table:       table,
			PresentOn:   presentOn,
			MissingFrom: missingFrom,
		})
	}
	sort.Strings(tables)
	sort.Slice(missing, func(i, j int) bool {
		return missing[i].Table < missing[j].Table
	})
	return tables, missing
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
		summary, err := task.diffTables("Repset diff", "repset "+task.RepsetName, "")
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
