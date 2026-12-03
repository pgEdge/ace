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

package common

import (
	"errors"
	"fmt"

	"github.com/pgedge/ace/pkg/types"
)

// ACEVersion is the version of this ACE build. main sets it at start. A
// command writes it on a node when it takes a table, so that another ACE
// process can name the version of the holder.
var ACEVersion = "dev"

// ExitIncomplete is the exit code of a diff whose result is not complete,
// for example a Merkle tree diff that did not read the changes of CDC on a
// node and compared the tree as it was.
const ExitIncomplete = 3

// ExitTableBusy is the exit code of a command that did nothing because
// another ACE process works with its table.
const ExitTableBusy = 4

// ErrTableBusy means that another ACE process works with the table, so the
// command did nothing. A later retry is the right action. Check it with
// errors.Is.
var ErrTableBusy = errors.New("another ACE process works with the table")

// TableBusyError says which table is busy on which node, and who holds it.
// Table is empty when a command that works on the whole node, such as
// mtree teardown, finds another command whose table is not known.
type TableBusyError struct {
	Node   string
	Table  string
	Holder *types.TableHolder
}

// Error names the table, the node and the holder, and says how to stop a
// holder that hangs.
func (e *TableBusyError) Error() string {
	what := "table " + e.Table
	if e.Table == "" {
		what = "a table"
	}
	msg := fmt.Sprintf("%s is busy on node %s: %v (%s); nothing was done",
		what, e.Node, ErrTableBusy, e.Holder)
	if e.Holder != nil && e.Holder.BackendPID != 0 {
		msg += fmt.Sprintf(". HINT: if that process hangs, stop it with "+
			"\"SELECT pg_terminate_backend(%d)\" on node %s", e.Holder.BackendPID, e.Node)
	}
	return msg
}

// Is makes errors.Is(err, ErrTableBusy) true for a TableBusyError.
func (e *TableBusyError) Is(target error) bool { return target == ErrTableBusy }

// ExitCode is the exit code of the process for this error.
func (e *TableBusyError) ExitCode() int { return ExitTableBusy }
