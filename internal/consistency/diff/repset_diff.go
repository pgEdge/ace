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
	"maps"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/internal/infra/db"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/logger"
	"github.com/pgedge/ace/pkg/taskstore"
	"github.com/pgedge/ace/pkg/types"
)

type RepsetDiffCmd struct {
	types.Task

	ClusterName       string
	DBName            string
	RepsetName        string
	Nodes             string
	Quiet             bool
	SkipTables        string
	SkipFile          string
	skipTablesList    []string
	tableList         []string
	missingTables     []MissingTableInfo
	nodeList          []string
	clusterNodes      []map[string]any
	database          types.Database
	ConnectionPool    *pgxpool.Pool
	ConcurrencyFactor float64
	MaxConnections    int
	// BlockTimeout and RunTimeout are passed to the table-diff of each
	// table. nil means the value from ace.yaml.
	BlockTimeout      *int
	RunTimeout        *int
	BlockSize         int
	CompareUnitSize   int
	Output            string
	TableFilter       string
	OverrideBlockSize bool
	// Slicer is the way to cut each table into blocks: auto, cutter or
	// sample. Empty means table_diff.slicer from the config, or auto.
	Slicer string
	Ctx    context.Context
	// RunSummary, when it is set, gets the outcome of each table of the run.
	RunSummary *utils.RunSummary

	ClientRole   string
	InvokeMethod string

	SkipDBUpdate  bool
	TaskStore     *taskstore.Store
	TaskStorePath string
}

func (c *RepsetDiffCmd) GetClusterName() string              { return c.ClusterName }
func (c *RepsetDiffCmd) GetDBName() string                   { return c.DBName }
func (c *RepsetDiffCmd) SetDBName(name string)               { c.DBName = name }
func (c *RepsetDiffCmd) GetNodes() string                    { return c.Nodes }
func (c *RepsetDiffCmd) GetNodeList() []string               { return c.nodeList }
func (c *RepsetDiffCmd) SetNodeList(nodes []string)          { c.nodeList = nodes }
func (c *RepsetDiffCmd) SetDatabase(db types.Database)       { c.database = db }
func (c *RepsetDiffCmd) GetClusterNodes() []map[string]any   { return c.clusterNodes }
func (c *RepsetDiffCmd) SetClusterNodes(cn []map[string]any) { c.clusterNodes = cn }

func NewRepsetDiffTask() *RepsetDiffCmd {
	return &RepsetDiffCmd{
		Task: types.Task{
			TaskID:     uuid.NewString(),
			TaskType:   taskstore.TaskTypeRepsetDiff,
			TaskStatus: taskstore.StatusPending,
		},
		BlockSize: config.DefaultBlockSize,
		Ctx:       context.Background(),
	}
}

func (c *RepsetDiffCmd) connOpts() auth.ConnectionOptions {
	return auth.ConnectionOptions{PoolSize: c.MaxConnections}
}

func (c *RepsetDiffCmd) parseSkipList() error {
	var tables []string
	if c.SkipTables != "" {
		tables = append(tables, strings.Split(c.SkipTables, ",")...)
	}
	if c.SkipFile != "" {
		file, err := os.Open(c.SkipFile)
		if err != nil {
			return fmt.Errorf("could not open skip file: %w", err)
		}
		defer file.Close()
		scanner := bufio.NewScanner(file)
		for scanner.Scan() {
			tables = append(tables, scanner.Text())
		}
		if err := scanner.Err(); err != nil {
			return fmt.Errorf("error reading skip file: %w", err)
		}
	}
	c.skipTablesList = tables
	return nil
}

// skipsTable reports whether --skip-tables or --skip-file names the table
// name. The name has its schema.
func (c *RepsetDiffCmd) skipsTable(name string) bool {
	return slices.ContainsFunc(c.skipTablesList, func(s string) bool {
		return strings.TrimSpace(s) == name
	})
}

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
	if len(c.clusterNodes) == 0 {
		return fmt.Errorf("no nodes found in cluster config")
	}

	// Query repset tables from every node that has the repset and build a union.
	// In a uni-directional setup the repset may only exist on the publisher,
	// so every node is checked for the tables of the union.
	tablePresence := make(map[string]map[string]bool)
	relNames := make(map[string]queries.QualifiedName)
	// unsupported records relations refused by the pre-check on any node,
	// keyed by qualified name, with the node and reason. A relation that is
	// a plain heap table on one node but has a foreign child on another must
	// be left out everywhere, or table-diff fails the run on the second node.
	unsupported := make(map[string]string) // table -> {nodeName: true}
	var repsetNodeNames, clusterNodeNames []string

	for _, nodeInfo := range c.clusterNodes {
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
		return fmt.Errorf("repset %s not found on any node", c.RepsetName)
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
	utils.ApplyDatabaseCredentials(info, c.database)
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
	for _, nodeInfo := range c.clusterNodes {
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

func (c *RepsetDiffCmd) Validate() error {
	if c.ClusterName == "" {
		return fmt.Errorf("cluster name is required")
	}
	if c.RepsetName == "" {
		return fmt.Errorf("repset name is required")
	}
	cfg := config.Get()
	if c.MaxConnections < 0 || c.MaxConnections > config.MaxConnectionsPerNode {
		return fmt.Errorf("max_connections must be between 1 and %d (or 0 to take the value from the configuration file), got %d",
			config.MaxConnectionsPerNode, c.MaxConnections)
	}
	if err := cfg.CheckConnectionLimits(); err != nil {
		return err
	}
	if _, err := configuredSlicer(c.Slicer, cfg); err != nil {
		return err
	}
	output, err := utils.NormalizeDiffOutput(c.Output)
	if err != nil {
		return err
	}
	c.Output = output
	return nil
}

// RepsetDiff runs a table-diff for each table of the replication set and
// prints a summary. It does not start the next table after the context of
// the task is done, and then returns the cause of the stop.
func RepsetDiff(task *RepsetDiffCmd) (err error) {
	if err := task.RunChecks(false); err != nil {
		return err
	}

	startTime := time.Now()

	if strings.TrimSpace(task.TaskID) == "" {
		task.TaskID = uuid.NewString()
	}
	if task.Task.TaskType == "" {
		task.Task.TaskType = taskstore.TaskTypeRepsetDiff
	}
	task.Task.StartedAt = startTime
	task.Task.TaskStatus = taskstore.StatusRunning
	task.Task.ClusterName = task.ClusterName

	var recorder *taskstore.Recorder
	if !task.SkipDBUpdate {
		rec, recErr := taskstore.NewRecorder(task.TaskStore, task.TaskStorePath)
		if recErr != nil {
			logger.Warn("repset-diff: unable to initialise task store (%v)", recErr)
		} else {
			recorder = rec
			if task.TaskStore == nil && rec.Store() != nil {
				task.TaskStore = rec.Store()
			}

			ctx := map[string]any{
				"repset":       task.RepsetName,
				"tables_total": len(task.tableList),
				"skip_tables":  task.SkipTables,
				"skip_file":    task.SkipFile,
				"table_filter": task.TableFilter,
			}

			record := taskstore.Record{
				TaskID:      task.TaskID,
				TaskType:    taskstore.TaskTypeRepsetDiff,
				Status:      taskstore.StatusRunning,
				ClusterName: task.ClusterName,
				StartedAt:   startTime,
				TaskContext: ctx,
			}

			if err := recorder.Create(record); err != nil {
				logger.Warn("repset-diff: unable to write initial task status (%v)", err)
			}
		}
	}

	var tablesProcessed, tablesFailed int
	var failedTables []FailedTableInfo
	var skippedTables []string
	var summary DiffSummary

	defer func() {
		finishedAt := time.Now()
		task.Task.FinishedAt = finishedAt
		task.Task.TimeTaken = finishedAt.Sub(startTime).Seconds()

		status := taskstore.StatusFailed
		if err == nil {
			status = taskstore.StatusCompleted
		}
		task.Task.TaskStatus = status

		if recorder != nil && recorder.Created() {
			ctx := map[string]any{
				"tables_total":   len(task.tableList),
				"tables_diffed":  tablesProcessed,
				"tables_failed":  tablesFailed,
				"tables_skipped": len(skippedTables) + len(summary.UnreadableTables),
			}
			if len(failedTables) > 0 {
				names := make([]string, len(failedTables))
				for i, ft := range failedTables {
					names[i] = ft.Table
				}
				ctx["failed_tables"] = names
			}
			if err != nil {
				ctx["error"] = err.Error()
			}

			updateErr := recorder.Update(taskstore.Record{
				TaskID:      task.TaskID,
				Status:      status,
				FinishedAt:  finishedAt,
				TimeTaken:   task.Task.TimeTaken,
				TaskContext: ctx,
			})
			if updateErr != nil {
				logger.Warn("repset-diff: unable to update task status (%v)", updateErr)
			}
		}

		if recorder != nil && recorder.OwnsStore() {
			storePtr := recorder.Store()
			if closeErr := recorder.Close(); closeErr != nil {
				logger.Warn("repset-diff: failed to close task store (%v)", closeErr)
			}
			if storePtr != nil && task.TaskStore == storePtr {
				task.TaskStore = nil
			}
		}
	}()

	for _, tableName := range task.tableList {
		// When the context of the command is done, for example after a
		// signal, stop the whole command, not only the current table.
		if stopCause(task.Ctx) != nil {
			break
		}

		if task.skipsTable(tableName) {
			if !task.Quiet {
				logger.Info("Skipping table: %s", tableName)
			}
			skippedTables = append(skippedTables, tableName)
			continue
		}

		if !task.Quiet {
			logger.Info("Diffing table: %s", tableName)
		}

		tdTask := NewTableDiffTask()
		tdTask.ClusterName = task.ClusterName
		tdTask.DBName = task.DBName
		tdTask.Nodes = task.Nodes
		tdTask.QualifiedTableName = tableName
		tdTask.ConcurrencyFactor = task.ConcurrencyFactor
		tdTask.MaxConnections = task.MaxConnections
		tdTask.BlockTimeout = task.BlockTimeout
		tdTask.RunTimeout = task.RunTimeout
		tdTask.BlockSize = task.BlockSize
		tdTask.CompareUnitSize = task.CompareUnitSize
		tdTask.Output = task.Output
		tdTask.TableFilter = task.TableFilter
		tdTask.OverrideBlockSize = task.OverrideBlockSize
		tdTask.Slicer = task.Slicer
		tdTask.QuietMode = task.Quiet
		tdTask.Ctx = task.Ctx
		tdTask.SkipDBUpdate = task.SkipDBUpdate
		tdTask.TaskStore = task.TaskStore
		tdTask.TaskStorePath = task.TaskStorePath

		if err := tdTask.Validate(); err != nil {
			logger.Warn("validation for table %s failed: %v", tableName, err)
			tablesFailed++
			failedTables = append(failedTables, FailedTableInfo{Table: tableName, Err: err})
			continue
		}

		if err := tdTask.RunChecks(true); err != nil {
			if summary.SkipIfUnreadable(tableName, err, task.Quiet) {
				continue
			}
			logger.Warn("checks for table %s failed: %v", tableName, err)
			tablesFailed++
			failedTables = append(failedTables, FailedTableInfo{Table: tableName, Err: err})
			continue
		}
		if err := tdTask.ExecuteTask(); err != nil {
			logger.Warn("error during comparison for table %s: %v", tableName, err)
			tablesFailed++
			failedTables = append(failedTables, FailedTableInfo{Table: tableName, Err: err})
			continue
		}

		summary.AddCompared(tableName, tdTask)
		tablesProcessed++
	}

	summary.FailedTables = failedTables
	summary.SkippedTables = append(skippedTables, summary.SkippedTables...)
	summary.MissingTables = task.missingTables
	if task.RunSummary != nil {
		summary.FillRunSummary(task.RunSummary)
	}
	summaryErr := summary.PrintAndFinalize("Repset diff", "repset "+task.RepsetName)
	if cause := stopCause(task.Ctx); cause != nil {
		return fmt.Errorf("repset diff stopped before all tables were compared: %w", cause)
	}
	return summaryErr
}

func (task *RepsetDiffCmd) CloneForSchedule(ctx context.Context) *RepsetDiffCmd {
	clone := NewRepsetDiffTask()
	clone.ClusterName = task.ClusterName
	clone.DBName = task.DBName
	clone.RepsetName = task.RepsetName
	clone.Nodes = task.Nodes
	clone.SkipTables = task.SkipTables
	clone.SkipFile = task.SkipFile
	clone.Quiet = task.Quiet
	clone.BlockSize = task.BlockSize
	clone.ConcurrencyFactor = task.ConcurrencyFactor
	clone.MaxConnections = task.MaxConnections
	clone.BlockTimeout = task.BlockTimeout
	clone.RunTimeout = task.RunTimeout
	clone.CompareUnitSize = task.CompareUnitSize
	clone.Output = task.Output
	clone.TableFilter = task.TableFilter
	clone.OverrideBlockSize = task.OverrideBlockSize
	clone.Slicer = task.Slicer
	clone.SkipDBUpdate = task.SkipDBUpdate
	clone.TaskStore = task.TaskStore
	clone.TaskStorePath = task.TaskStorePath
	clone.Ctx = ctx
	return clone
}
