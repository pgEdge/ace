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

	"github.com/google/uuid"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/taskstore"
	"github.com/pgedge/ace/pkg/types"
)

// Command is one run of a command. ExecuteTask needs what Validate and
// RunChecks found, so the three run in this order.
type Command interface {
	// Validate checks the options and fills the values that are not set.
	Validate() error
	// RunChecks connects to the nodes and checks that the command can run
	// there. With skipValidation it does not call Validate first.
	RunChecks(skipValidation bool) error
	// ExecuteTask does the work and records the task in the task store.
	ExecuteTask() error
}

// Prepare runs the steps of cmd before ExecuteTask. Its error names the step
// that failed and wraps the error of that step.
func Prepare(cmd Command) error {
	if err := cmd.Validate(); err != nil {
		return fmt.Errorf("validation failed: %w", err)
	}
	if err := cmd.RunChecks(true); err != nil {
		return fmt.Errorf("checks failed: %w", err)
	}
	return nil
}

// Run runs all steps of cmd. Its error names the step that failed and wraps
// the error of that step.
func Run(cmd Command) error {
	if err := Prepare(cmd); err != nil {
		return err
	}
	if err := cmd.ExecuteTask(); err != nil {
		return fmt.Errorf("execution failed: %w", err)
	}
	return nil
}

// DiffOptions are the options that every command that compares rows has.
// schema-diff and repset-diff give them to the table-diff of each table.
type DiffOptions struct {
	DBName string
	// Nodes is a list of node names with commas between them, or all.
	Nodes string

	BlockSize         int
	OverrideBlockSize bool
	// Slicer is the way to cut a table into blocks: auto, cutter or sample.
	// Empty means table_diff.slicer from the config, or auto.
	Slicer            string
	ConcurrencyFactor float64
	MaxConnections    int
	// BlockTimeout and RunTimeout limit, in seconds, one query on one block
	// and the whole run of one table. nil means the value from ace.yaml; 0
	// means no limit.
	BlockTimeout *int
	RunTimeout   *int
	// CompareUnitSize is no longer used. It is kept so that old settings,
	// jobs and API requests still work, and a run warns about it.
	CompareUnitSize int

	TableFilter string
	// Output is the report to write next to the result of each table: none,
	// json or html.
	Output    string
	QuietMode bool
}

// DiffCommand is the common part of the commands that compare rows: the
// task and its record, the options, and the nodes that the options select.
type DiffCommand struct {
	types.Task
	types.DerivedFields
	taskstore.StoreOptions
	DiffOptions

	ClientRole string

	Ctx context.Context
}

// newDiffCommand returns a command of the given task type with a new task
// ID and the default options.
func newDiffCommand(taskType string) DiffCommand {
	return DiffCommand{
		Task: types.Task{
			TaskID:     uuid.NewString(),
			TaskType:   taskType,
			TaskStatus: taskstore.StatusPending,
		},
		DiffOptions: DiffOptions{
			BlockSize:         config.DefaultBlockSize,
			ConcurrencyFactor: config.DefaultConcurrencyFactor,
		},
		Ctx: context.Background(),
	}
}

// Common returns the common part of the command that embeds c.
func (c *DiffCommand) Common() *DiffCommand { return c }

// inherit takes the cluster, the options and the task store of parent. The
// task ID and everything that a run of parent found stay with parent.
func (c *DiffCommand) inherit(ctx context.Context, parent *DiffCommand) {
	c.ClusterName = parent.ClusterName
	c.DiffOptions = parent.DiffOptions
	c.StoreOptions = parent.StoreOptions
	c.ClientRole = parent.ClientRole
	c.Ctx = ctx
}

// Validate checks the cluster name and the options. It writes the slicer and
// the output that the run uses to the options, also when they come from the
// configuration file or from the default. A command that has more options
// checks them after these.
func (c *DiffCommand) Validate() error {
	if c.ClusterName == "" {
		return fmt.Errorf("cluster name is required")
	}

	cfg := config.Get()
	if c.MaxConnections < 0 || c.MaxConnections > config.MaxConnectionsPerNode {
		return fmt.Errorf("max_connections must be between 1 and %d (or 0 to take the value from the configuration file), got %d",
			config.MaxConnectionsPerNode, c.MaxConnections)
	}
	if err := cfg.CheckConnectionLimits(); err != nil {
		return err
	}
	if _, _, err := c.timeLimits(); err != nil {
		return err
	}

	method, err := configuredSlicer(c.Slicer, cfg)
	if err != nil {
		return err
	}
	c.Slicer = method

	if cfg != nil && !c.OverrideBlockSize {
		if limit := cfg.TableDiff.MaxBlockSize; limit > 0 && c.BlockSize > limit {
			return fmt.Errorf("block row size should be <= %d", limit)
		}
		if c.BlockSize < cfg.TableDiff.MinBlockSize {
			return fmt.Errorf("block row size should be >= %d", cfg.TableDiff.MinBlockSize)
		}
	}
	if c.ConcurrencyFactor > 4.0 || c.ConcurrencyFactor <= 0 {
		return fmt.Errorf("invalid value range for concurrency_factor, must be > 0 and <= 4.0")
	}

	return c.normalizeOutput()
}

// normalizeOutput checks the output and writes its full form to the options.
func (c *DiffCommand) normalizeOutput() error {
	output, err := utils.NormalizeDiffOutput(c.Output)
	if err != nil {
		return err
	}
	c.Output = output
	return nil
}

// parseNodes reads the node names of the options into NodeList. command is
// the name of the command for the error about too few nodes.
func (c *DiffCommand) parseNodes(command string) error {
	nodeList, err := utils.ParseNodes(c.Nodes)
	if err != nil {
		return fmt.Errorf("nodes should be a comma-separated list of nodenames. E.g., nodes=\"n1,n2\". Error: %w", err)
	}
	c.NodeList = nodeList
	if c.Nodes != "all" && len(nodeList) == 1 {
		return fmt.Errorf("%s needs at least two nodes to compare", command)
	}
	return nil
}

// The methods below let the common code read the cluster information into
// the command.

func (c *DiffCommand) GetClusterName() string              { return c.ClusterName }
func (c *DiffCommand) GetDBName() string                   { return c.DBName }
func (c *DiffCommand) SetDBName(name string)               { c.DBName = name }
func (c *DiffCommand) GetNodes() string                    { return c.Nodes }
func (c *DiffCommand) GetNodeList() []string               { return c.NodeList }
func (c *DiffCommand) SetNodeList(nodes []string)          { c.NodeList = nodes }
func (c *DiffCommand) SetDatabase(db types.Database)       { c.Database = db }
func (c *DiffCommand) GetClusterNodes() []map[string]any   { return c.ClusterNodes }
func (c *DiffCommand) SetClusterNodes(cn []map[string]any) { c.ClusterNodes = cn }
