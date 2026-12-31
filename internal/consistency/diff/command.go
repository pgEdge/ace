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
	"strings"

	"github.com/google/uuid"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/taskstore"
	"github.com/pgedge/ace/pkg/types"
)

// Checks are the steps of a command before its work. RunChecks needs what
// Validate found, so they run in this order.
type Checks interface {
	// Validate checks the options and fills the values that are not set.
	Validate() error
	// RunChecks connects to the nodes and checks that the command can run
	// there. With skipValidation it does not call Validate first.
	RunChecks(skipValidation bool) error
}

// Command is one run of a command. ExecuteTask needs what the checks found, so
// it runs after them.
type Command interface {
	Checks
	// ExecuteTask does the work and records the task in the task store.
	ExecuteTask() error
}

// Prepare runs the checks of a command. Its error names the step
// that failed and wraps the error of that step.
func Prepare(cmd Checks) error {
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
//
// The names in the tags are the names of the options in a job and in the HTTP
// API. The flag of the command line is the same name with dashes.
type DiffOptions struct {
	DBName string `json:"dbname"`

	BlockSize         int  `json:"block_size"`
	OverrideBlockSize bool `json:"override_block_size"`
	// Slicer is the way to cut a table into blocks: auto, cutter or sample.
	// Empty means table_diff.slicer from the config, or auto.
	Slicer            string  `json:"slicer"`
	ConcurrencyFactor float64 `json:"concurrency_factor"`
	MaxConnections    int     `json:"max_connections"`
	// BlockTimeout and RunTimeout limit, in seconds, one query on one block
	// and the whole run of one table. nil means the value from ace.yaml; 0
	// means no limit.
	BlockTimeout *int `json:"block_timeout"`
	RunTimeout   *int `json:"run_timeout"`
	// CompareUnitSize is no longer used. It is kept so that old settings,
	// jobs and API requests still work, and a run warns about it.
	CompareUnitSize int `json:"compare_unit_size"`

	TableFilter string `json:"table_filter"`
	// Output is the report to write next to the result of each table: none,
	// json or html.
	Output    string `json:"output"`
	QuietMode bool   `json:"quiet"`
}

// Complete sets the options that a job or a request does not give: to the
// value from cfg, or to the default if cfg has none.
func (o *DiffOptions) Complete(cfg *config.Config) {
	var defaults config.DiffConfig
	if cfg != nil {
		defaults = cfg.TableDiff
	}
	o.DBName = strings.TrimSpace(o.DBName)
	o.TableFilter = strings.TrimSpace(o.TableFilter)
	if o.BlockSize == 0 {
		o.BlockSize = defaults.BlockSize()
	}
	if o.ConcurrencyFactor == 0 {
		o.ConcurrencyFactor = defaults.ConcurrencyFactor
	}
	if o.ConcurrencyFactor == 0 {
		o.ConcurrencyFactor = config.DefaultConcurrencyFactor
	}
}

// DiffCommand is the common part of the commands that compare rows: the
// task and its record, the options, and the nodes that the options select.
type DiffCommand struct {
	types.Task
	types.DerivedFields
	taskstore.StoreOptions
	DiffOptions

	// Nodes is a list of node names with commas between them, or all. It is
	// not in the options because a job and a request give the list in
	// different forms.
	Nodes string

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

// inherit takes the cluster, the list of nodes, the options and the task store
// of parent. The task ID and everything that a run of parent found, such as
// the selected nodes, stay with parent.
func (c *DiffCommand) inherit(ctx context.Context, parent *DiffCommand) {
	c.ClusterName = parent.ClusterName
	c.DiffOptions = parent.DiffOptions
	c.Nodes = parent.Nodes
	c.StoreOptions = parent.StoreOptions
	c.ClientRole = parent.ClientRole
	c.Ctx = ctx
}

// checkOptions checks the cluster name and the options with the configuration
// cfg, which can be nil. It writes the slicer and the output that the run uses
// to the options, also when they come from cfg or from the default. It does not
// read a file or connect to a node. A command that has more options checks them
// after these.
func (c *DiffCommand) checkOptions(cfg *config.Config) error {
	if c.ClusterName == "" {
		return fmt.Errorf("cluster name is required")
	}

	if c.MaxConnections < 0 || c.MaxConnections > config.MaxConnectionsPerNode {
		return fmt.Errorf("max_connections must be between 1 and %d (or 0 to take the value from the configuration file), got %d",
			config.MaxConnectionsPerNode, c.MaxConnections)
	}
	if err := cfg.CheckConnectionLimits(); err != nil {
		return err
	}
	if _, _, err := c.timeLimits(cfg); err != nil {
		return err
	}

	method, err := configuredSlicer(c.Slicer, cfg)
	if err != nil {
		return err
	}
	c.Slicer = method

	if c.BlockSize <= 0 {
		return fmt.Errorf("block row size should be > 0")
	}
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

// checkNodeList checks the form of the list of nodes before the run reads the
// cluster configuration. command is the name of the command for the error
// about too few nodes.
func (c *DiffCommand) checkNodeList(command string) error {
	names, err := utils.ParseNodes(c.Nodes)
	if err != nil {
		return err
	}
	if len(names) == 1 {
		return fmt.Errorf("%s needs at least two nodes to compare", command)
	}
	return nil
}

// selectNodes reads the cluster configuration and keeps the nodes that the
// options select.
func (c *DiffCommand) selectNodes(command string) error {
	nodes, err := selectNodes(command, c.ClusterName, c.DBName, c.Nodes)
	if err != nil {
		return err
	}
	c.ClusterNodes = nodes
	return nil
}

// selectNodes returns the nodes of the cluster that list selects. A command
// that compares nodes needs at least two of them. It checks this before the
// first connection: otherwise an error from reading a node hides it.
func selectNodes(command, clusterName, dbName, list string) ([]types.Node, error) {
	nodes, _, err := utils.SelectNodes(clusterName, dbName, list)
	if err != nil {
		return nil, fmt.Errorf("error loading cluster information: %w", err)
	}
	if len(nodes) < 2 {
		return nil, fmt.Errorf("%s needs at least two nodes to compare, but %d node(s) were selected", command, len(nodes))
	}
	return nodes, nil
}
