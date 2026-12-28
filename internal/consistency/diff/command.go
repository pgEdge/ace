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

	"github.com/google/uuid"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/taskstore"
	"github.com/pgedge/ace/pkg/types"
)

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
		DiffOptions: DiffOptions{BlockSize: config.DefaultBlockSize},
		Ctx:         context.Background(),
	}
}

// inherit takes the cluster, the options and the task store of parent. The
// task ID and everything that a run of parent found stay with parent.
func (c *DiffCommand) inherit(ctx context.Context, parent *DiffCommand) {
	c.ClusterName = parent.ClusterName
	c.DiffOptions = parent.DiffOptions
	c.StoreOptions = parent.StoreOptions
	c.ClientRole = parent.ClientRole
	c.Ctx = ctx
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
