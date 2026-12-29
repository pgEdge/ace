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
	"errors"
	"fmt"
	"strings"

	"github.com/pgedge/ace/internal/consistency/blockmap"
	"github.com/pgedge/ace/internal/consistency/slicer"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/logger"
)

// compareWithBlockLists runs table-diff on task, which passed its checks. When
// the table has a usable block list, it first compares the block lists and
// lets table-diff compare only the rows of the blocks that differ. Some
// problems with the block lists stop table-diff with an error. Without a block
// list, or after any other problem with it, table-diff compares the whole
// table. The run timeout of table-diff applies to the comparison of the rows.
func compareWithBlockLists(task *TableDiffTask) error {
	filter, ok, skipped, err := narrowWithBlockmap(task)
	if err != nil {
		return err
	}
	if ok && filter == "FALSE" {
		logger.Info("blockmap: all blocks of %s are equal on all nodes; no rows to compare", task.QualifiedTableName)
		return incompleteError(skipped)
	}
	if ok {
		task.TableFilter = filter
		task.FilterMayBeEmpty = true
	}
	if err := task.ExecuteTask(); err != nil {
		return err
	}
	return incompleteError(skipped)
}

// incompleteError returns an error with exit code utils.ExitIncomplete if
// the block lists were used without reading the slot of blockmap on the
// nodes skipped, and nil otherwise.
func incompleteError(skipped []string) error {
	if len(skipped) == 0 {
		return nil
	}
	return &utils.ExitCodeError{
		Code: utils.ExitIncomplete,
		Err: fmt.Errorf("the diff is incomplete: another process read the slot of blockmap on node(s) %s, "+
			"so the comparison used only the changes marked so far there", strings.Join(skipped, ", ")),
	}
}

// narrowSkipReason returns why the block lists cannot narrow the
// comparison of task, or "". --against-origin, --until and the sample
// slicer take no row filter. A row filter of the user can depend on other
// tables, so it can keep other rows on each node of a block with the same
// hash.
func narrowSkipReason(task *TableDiffTask) string {
	switch {
	case task.AgainstOrigin != "" || task.Until != "":
		return "--against-origin and --until take no filter of blocks"
	case task.Slicer == slicer.MethodSample:
		return "the sample slicer takes no row filter"
	case strings.TrimSpace(task.TableFilter) != "":
		return "a table filter can keep other rows on each node"
	}
	return ""
}

// narrowWithBlockmap returns the filter of the blocks that differ, and true,
// when the table of task has a usable block list and the comparison can use
// it, and the nodes where it did not read the slot of blockmap. It returns
// an error when a problem with the block lists must stop table-diff.
func narrowWithBlockmap(task *TableDiffTask) (string, bool, []string, error) {
	if reason := narrowSkipReason(task); reason != "" {
		logger.Debug("blockmap: %s; comparing the whole table", reason)
		return "", false, nil, nil
	}
	bm := blockmap.NewTask()
	bm.ClusterName = task.ClusterName
	bm.DBName = task.DBName
	bm.Nodes = task.Nodes
	bm.QualifiedTableName = task.QualifiedTableName
	bm.MaxConnections = task.MaxConnections
	bm.Ctx = task.Ctx
	filter, err := bm.Narrow()
	if err != nil {
		return "", false, nil, narrowError(err)
	}
	logger.Info("blockmap: comparing only the rows of the blocks that differ")
	return filter, true, bm.SlotSkippedNodes, nil
}

// narrowError returns the error that stops table-diff after the block
// lists failed with err, or nil when table-diff compares the whole table.
// It returns an error when the table does not have block lists of one
// build on every selected node, so the blocks of the nodes can differ,
// when the block lists fail the structural check, or when another blockmap
// command is in the way. Otherwise it logs err: as a warning, unless no
// selected node has a block list of the table.
func narrowError(err error) error {
	switch {
	case errors.Is(err, blockmap.ErrNotOnAllNodes), errors.Is(err, blockmap.ErrStructure), errors.Is(err, utils.ErrTableBusy):
		return fmt.Errorf("blockmap: %w", err)
	case errors.Is(err, blockmap.ErrNoBlockList):
		logger.Debug("blockmap: %v; comparing the whole table", err)
	default:
		logger.Warn("blockmap: %v; comparing the whole table", err)
	}
	return nil
}
