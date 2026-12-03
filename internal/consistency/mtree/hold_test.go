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

package mtree

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/internal/consistency/claim"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/types"
)

// TestCommandOfMode checks the command of each mode that takes tables and
// the name of the command.
func TestCommandOfMode(t *testing.T) {
	for mode, want := range map[string]string{
		"build":          "mtree build",
		"update":         "mtree update",
		"diff":           "mtree table-diff",
		"teardown-table": "mtree teardown-table",
		"teardown":       "mtree teardown",
		"listen":         "mtree listen",
	} {
		cmd, err := commandOfMode(mode)
		if err != nil {
			t.Fatalf("mode %q: %v", mode, err)
		}
		if cmd.String() != want {
			t.Errorf("mode %q: command %q, want %q", mode, cmd, want)
		}
	}
	for _, mode := range []string{"", "init", "rerun"} {
		if _, err := commandOfMode(mode); err == nil {
			t.Errorf("mode %q takes tables", mode)
		}
	}
}

// TestPoolOptionsHoldConnection checks that the connection that holds the
// tables fits in the pool of each command: the pool of a build or a diff
// has room for the workers and the tree transaction, and the holding
// connection runs that transaction.
func TestPoolOptionsHoldConnection(t *testing.T) {
	m := &MerkleTreeTask{MaxCpuRatio: 0.5, MaxConnections: 4}
	for _, cmd := range []command{cmdBuild, cmdDiff, cmdUpdate, cmdTeardownTable, cmdTeardown} {
		opts, err := m.poolOptions(cmd)
		if err != nil {
			t.Fatalf("%s: %v", cmd, err)
		}
		if opts.PoolSize > m.MaxConnections {
			t.Errorf("%s: pool of %d connections is over the limit %d", cmd, opts.PoolSize, m.MaxConnections)
		}
	}
	opts, err := m.poolOptions(cmdListen)
	if err != nil || opts.PoolSize != 1 {
		t.Errorf("listen: pool of %d connections, error %v; want 1", opts.PoolSize, err)
	}
}

// TestIncompleteError checks that a diff that skipped the changes of CDC
// on some nodes gives exit code ExitIncomplete and names these nodes.
func TestIncompleteError(t *testing.T) {
	m := &MerkleTreeTask{}
	if err := m.IncompleteError(); err != nil {
		t.Fatalf("a complete diff: %v", err)
	}
	m.CDCSkippedNodes = []string{"n1", "n2"}
	err := m.IncompleteError()
	var withCode interface{ ExitCode() int }
	if !errors.As(err, &withCode) || withCode.ExitCode() != utils.ExitIncomplete {
		t.Fatalf("an incomplete diff: %v", err)
	}
	if !strings.Contains(err.Error(), "n1, n2") {
		t.Errorf("message %q does not name the nodes", err)
	}
}

// TestListenBusy checks that only a table held by mtree listen counts as
// held by listen.
func TestListenBusy(t *testing.T) {
	listen := &utils.TableBusyError{Node: "n1", Table: "public.t", Holder: &types.TableHolder{Command: "mtree listen", BackendPID: 7}}
	if listenBusy(fmt.Errorf("wrapped: %w", listen)) == nil {
		t.Error("a table held by mtree listen is not seen as such")
	}
	other := &utils.TableBusyError{Node: "n1", Table: "public.t", Holder: &types.TableHolder{Command: "mtree build", BackendPID: 7}}
	if listenBusy(other) != nil {
		t.Error("a table held by mtree build is seen as held by listen")
	}
	if listenBusy(&utils.TableBusyError{Node: "n1", Table: "public.t", Holder: &types.TableHolder{BackendPID: 7}}) != nil {
		t.Error("a holder without a description is seen as mtree listen")
	}
}

// TestReleaseNothingHeld checks that a release with no held tables does
// nothing and does not fail.
func TestReleaseNothingHeld(t *testing.T) {
	m := &MerkleTreeTask{}
	m.ReleaseTables()
	release, err := (&MerkleTreeTask{held: &held{}}).holdFor(cmdUpdate)
	if err != nil {
		t.Fatal(err)
	}
	release()
}

// TestSessionName checks that the application_name of a task fits in 63
// bytes, reads back, and differs between two tasks.
func TestSessionName(t *testing.T) {
	m := &MerkleTreeTask{}
	c := claim.Claim{OID: 4294967295, All: true}
	name := m.sessionName(cmdTeardownTable, c)
	if len(name) > 63 {
		t.Fatalf("sessionName = %q is longer than 63 bytes", name)
	}
	s := claim.ParseSession(queries.ClaimSession{PID: 7, AppName: name})
	if !s.Valid || s.Command != "mtree teardown-table" || s.Claim != c || s.Tag != m.sessionTag {
		t.Fatalf("ParseSession(%q) = %+v", name, s)
	}
	if (&MerkleTreeTask{}).sessionName(cmdUpdate, claim.Claim{}) == m.sessionName(cmdUpdate, claim.Claim{}) {
		t.Fatal("two tasks have the same application_name")
	}
}
