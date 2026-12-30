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

// Package blockmap keeps an ordered list of block hashes of a table on every
// node and keeps it fresh with logical decoding, so that a table diff only
// hashes again the blocks that changed.
package blockmap

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/types"
)

// ErrAlreadyInitialised means that blockmap init already ran on a node.
var ErrAlreadyInitialised = errors.New("blockmap is already initialised")

// ErrForeignSchema means that the schema named in blockmap.schema exists, but
// blockmap init did not create it.
var ErrForeignSchema = errors.New("the schema exists, but blockmap init did not create it")

// ErrNameInUse means that a publication or a replication slot with the
// name that blockmap uses exists on a node, and blockmap init did not
// create it.
var ErrNameInUse = errors.New("the name is in use, and blockmap init did not create it")

// ErrStaleBlockList means that a block list was hashed with another hash
// algorithm than the current run uses, or for another definition of its
// table.
var ErrStaleBlockList = errors.New("the block list must be built again")

// ErrListsChanged means that the block lists changed while a command read
// or used them.
var ErrListsChanged = errors.New("the block lists changed")

// ErrSlotBusy means that another process, such as blockmap listen, uses the
// replication slot of blockmap on a node.
var ErrSlotBusy = errors.New("the replication slot of blockmap is used by another process")

// ErrNotOnAllNodes means that blockmap or the block lists of a table are
// not the same on the nodes. table-diff returns it when its table has a
// block list on some of the selected nodes only, or block lists of
// different generations, from different builds or from a split that did
// not finish on every node. listen and update return it when blockmap
// exists on some of the nodes only.
var ErrNotOnAllNodes = errors.New("blockmap is not the same on the nodes")

// generationLayout is the form in which messages show a generation.
const generationLayout = "2006-01-02 15:04:05.000000 UTC"

// newGeneration returns the generation of a new block list: the current
// time in UTC, cut to microseconds, the precision that timestamptz stores.
// If that time is not later than after, the latest generation that a block
// list of the table had on any node, it returns after plus one
// microsecond, so a new block list never has the generation of an old one,
// even if the clocks of the hosts differ.
func newGeneration(after time.Time) time.Time {
	g := time.Now().UTC().Truncate(time.Microsecond)
	if next := after.UTC().Add(time.Microsecond); g.Before(next) {
		return next
	}
	return g
}

// changesStructure reports whether the command of the task changes
// something that must be the same on all nodes: blockmap itself, or the
// blocks of a table. Such a command works only on every node of the
// cluster. Every command that changes blockmap or a block list on a node
// must be in this list.
func (t *Task) changesStructure() bool {
	switch t.command {
	case "init", "teardown", "build", "teardown-table":
		return true
	}
	return false
}

// partialError returns the error err of a command that changes the
// structure and stopped at node after it changed the nodes done. The error
// names the nodes done and asks to run the command again. When node is not
// in done, the error says that node may be changed too: its change can be
// applied even when the command gets an error, such as a lost answer to
// COMMIT.
func (t *Task) partialError(done []string, node string, err error) error {
	msg := fmt.Sprintf("blockmap %s stopped at node %s", t.command, node)
	if len(done) > 0 {
		msg += fmt.Sprintf("; it changed node(s) %s", strings.Join(done, ", "))
	}
	if !utils.Contains(done, node) {
		msg += fmt.Sprintf("; node %s may or may not be changed", node)
	}
	return fmt.Errorf("%w; %s. HINT: run blockmap %s again", err, msg, t.command)
}

// Task is one blockmap command.
type Task struct {
	types.Task
	types.DerivedFields

	DBName             string
	Nodes              string
	QualifiedTableName string
	QuietMode          bool
	// Force makes teardown stop a running listen.
	Force bool

	// BlockSize is the number of rows of a block that build aims for.
	BlockSize int
	// Workers is the number of hashing workers per node.
	Workers int

	// RehashInterval is how often listen hashes dirty blocks again.
	RehashInterval time.Duration
	// RehashBatch is the largest number of dirty blocks that listen hashes
	// again on a node each RehashInterval.
	RehashBatch int
	// MaxDirtyPct is the share of dirty blocks of a table, in percent,
	// above which table-diff compares the whole table instead of the
	// changed blocks.
	MaxDirtyPct float64
	// MaxConnections is the limit of connections per node of the
	// table-diff that uses the block lists, or 0 for the limit in ace.yaml.
	MaxConnections int
	// SlotSkippedNodes names the nodes where the work with the block lists
	// of table-diff did not read the slot of blockmap, because another
	// process read it. On these nodes the
	// comparison used only the changes marked so far.
	SlotSkippedNodes []string
	// poolSize is the size of the pool of each node, or 0 for the default
	// size.
	poolSize int
	// SlotWait bounds the time that build waits for the replication slot of
	// blockmap, and that listen waits for s when it starts, counted from
	// the first failed try. Zero means no limit.
	SlotWait time.Duration
	// waitStarted is the time of the first failed try of the command to get
	// the slot of blockmap, or zero if the command has not waited.
	waitStarted time.Time
	// command is the name of the running command, as the application_name
	// of its sessions shows it, for example "build".
	command string
	// sessionTag is the tag of the sessions of the run.
	sessionTag string
	// everyNode is true when the task works on every active node of the
	// cluster. Only such a task changes the structure of the block lists.
	everyNode bool

	Ctx context.Context
}

// NewTask returns a task on every node of the cluster, with a background
// context.
func NewTask() *Task {
	return &Task{
		DerivedFields: types.DerivedFields{
			ColTypes: make(map[string]map[string]string),
		},
		Nodes:          utils.AllNodes,
		BlockSize:      config.DefaultBlockSize,
		Workers:        4,
		RehashInterval: 10 * time.Second,
		RehashBatch:    1000,
		MaxDirtyPct:    30,
		SlotWait:       10 * time.Minute,
		Ctx:            context.Background(),
	}
}

// validateCommon reads the cluster and keeps the nodes of the task in
// ClusterNodes. It returns an error if a command that changes the structure
// does not work on every active node of the cluster. table-diff can give the
// nodes that it has already selected in ClusterNodes.
func (t *Task) validateCommon() error {
	if t.ClusterName == "" {
		return fmt.Errorf("cluster_name is a required argument")
	}
	if t.command == "table-diff" && len(t.ClusterNodes) > 0 {
		return nil
	}
	nodes, others, err := utils.SelectNodes(t.ClusterName, t.DBName, t.Nodes)
	if err != nil {
		return fmt.Errorf("error loading cluster information: %w", err)
	}
	if t.changesStructure() && len(others) > 0 {
		return fmt.Errorf("blockmap %s must change every node of cluster %s, and node(s) %s are not selected",
			t.command, t.ClusterName, strings.Join(others, ", "))
	}
	t.ClusterNodes = nodes
	t.everyNode = len(others) == 0
	return nil
}

// maxNameLen is the longest name in bytes that PostgreSQL keeps whole. A
// longer name is cut to this length.
const maxNameLen = 63

// slotNamePattern is the form of a replication slot name that PostgreSQL
// accepts: lower case letters, digits and underscores.
var slotNamePattern = regexp.MustCompile(`^[a-z0-9_]+$`)

// checkNames returns an error if the schema, the publication or the slot of
// blockmap in ace.yaml has a name that PostgreSQL does not keep whole, or if
// the slot name is not a valid slot name. PostgreSQL would fold an upper case
// letter of a slot name, and the recorded name would not be the name of the
// slot. Only init uses the names of the publication and the slot from
// ace.yaml; the other commands use the names that init recorded.
func checkNames() error {
	cfg := config.Get().BlockMap
	if !slotNamePattern.MatchString(cfg.Slot()) {
		return fmt.Errorf("blockmap.slot_name %q must have only lower case letters, digits and underscores", cfg.Slot())
	}
	names := []struct{ option, value string }{
		{"blockmap.schema", cfg.SchemaName()},
		{"blockmap.publication_name", cfg.Publication()},
		{"blockmap.slot_name", cfg.Slot()},
	}
	for _, n := range names {
		if len(n.value) > maxNameLen {
			return fmt.Errorf("%s %q is longer than %d bytes", n.option, n.value, maxNameLen)
		}
	}
	return nil
}
