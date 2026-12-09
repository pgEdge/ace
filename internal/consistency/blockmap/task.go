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
	"maps"
	"regexp"
	"strings"
	"time"

	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/logger"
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
// algorithm or basis encoding than the current run uses.
var ErrStaleBlockList = errors.New("the block list must be built again")

// ErrListsChanged means that the block lists of a node changed after a
// stream read them.
var ErrListsChanged = errors.New("the block lists changed")

// ErrSlotBusy means that another process, such as blockmap listen, uses the
// replication slot of blockmap on a node.
var ErrSlotBusy = errors.New("the replication slot of blockmap is used by another process")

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
	// SlotWait bounds the wait of build for the replication slot of
	// blockmap on a node.
	SlotWait time.Duration
	// command is the name of the running command, as the application_name
	// of its sessions shows it, for example "build".
	command string
	// sessionTag is the tag of the sessions of the run.
	sessionTag string

	Ctx context.Context
}

// NewTask returns a task with a background context.
func NewTask() *Task {
	return &Task{
		DerivedFields: types.DerivedFields{
			ColTypes:  make(map[string]map[string]string),
			PKeyTypes: make(map[string]string),
		},
		BlockSize:      10000,
		Workers:        4,
		RehashInterval: 10 * time.Second,
		RehashBatch:    1000,
		MaxDirtyPct:    30,
		SlotWait:       10 * time.Minute,
		Ctx:            context.Background(),
	}
}

func (t *Task) GetClusterName() string              { return t.ClusterName }
func (t *Task) GetDBName() string                   { return t.DBName }
func (t *Task) SetDBName(name string)               { t.DBName = name }
func (t *Task) GetNodes() string                    { return t.Nodes }
func (t *Task) GetNodeList() []string               { return t.NodeList }
func (t *Task) SetNodeList(nl []string)             { t.NodeList = nl }
func (t *Task) SetDatabase(db types.Database)       { t.Database = db }
func (t *Task) GetClusterNodes() []map[string]any   { return t.ClusterNodes }
func (t *Task) SetClusterNodes(cn []map[string]any) { t.ClusterNodes = cn }

// validateCommon reads the cluster and keeps the nodes of the task in
// ClusterNodes, with the credentials of the database.
func (t *Task) validateCommon() error {
	if t.ClusterName == "" {
		return fmt.Errorf("cluster_name is a required argument")
	}
	if strings.TrimSpace(t.Nodes) == "" {
		t.Nodes = "all"
	}
	nodeList, err := utils.ParseNodes(t.Nodes)
	if err != nil {
		return fmt.Errorf("nodes should be a comma-separated list of nodenames. Error: %w", err)
	}
	if len(nodeList) == 0 && t.Nodes != "all" {
		return fmt.Errorf("--nodes %q names no node; give node names or all", t.Nodes)
	}
	t.SetNodeList(nodeList)

	if err := utils.ReadClusterInfo(t); err != nil {
		return fmt.Errorf("error loading cluster information: %w", err)
	}
	logger.Info("Cluster %s exists", t.ClusterName)

	clusterNodes := t.selectNodes(nodeList)
	if err := checkNodeNames(nodeList, clusterNodes); err != nil {
		return err
	}
	if len(clusterNodes) == 0 {
		return fmt.Errorf("no node of cluster %s is selected", t.ClusterName)
	}
	if len(nodeList) == 0 {
		t.NodeList = nodeNames(clusterNodes)
	}
	t.ClusterNodes = clusterNodes
	return nil
}

// selectNodes returns the nodes of the cluster that are in nodeList, or
// all nodes for an empty nodeList, with the credentials of the database.
func (t *Task) selectNodes(nodeList []string) []map[string]any {
	var clusterNodes []map[string]any
	for _, nodeMap := range t.ClusterNodes {
		nameVal, _ := nodeMap["Name"].(string)
		if len(nodeList) > 0 && !utils.Contains(nodeList, nameVal) {
			continue
		}
		combined := make(map[string]any)
		maps.Copy(combined, nodeMap)
		utils.ApplyDatabaseCredentials(combined, t.Database)
		combined["Host"] = nodeMap["Host"]
		clusterNodes = append(clusterNodes, combined)
	}
	return clusterNodes
}

// checkNodeNames returns an error for the first name of nodeList that is
// not a node of clusterNodes.
func checkNodeNames(nodeList []string, clusterNodes []map[string]any) error {
	names := nodeNames(clusterNodes)
	for _, n := range nodeList {
		if !utils.Contains(names, n) {
			return fmt.Errorf("specified nodename %s not present in cluster", n)
		}
	}
	return nil
}

// nodeNames returns the names of nodes.
func nodeNames(nodes []map[string]any) []string {
	var names []string
	for _, node := range nodes {
		name, _ := node["Name"].(string)
		names = append(names, name)
	}
	return names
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
