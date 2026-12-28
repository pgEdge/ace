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

package cli

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/pgedge/ace/internal/consistency/blockmap"
	"github.com/pgedge/ace/internal/consistency/diff"
	"github.com/pgedge/ace/internal/consistency/slicer"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/config"
)

// TestNarrowSkipReason checks when the block lists are not used: with
// --against-origin or --until, with the sample slicer and with a table
// filter of the user. A plain comparison uses them.
func TestNarrowSkipReason(t *testing.T) {
	plain := diff.NewTableDiffTask()
	plain.Slicer = slicer.MethodAuto
	if reason := narrowSkipReason(plain); reason != "" {
		t.Fatalf("a plain comparison is skipped: %s", reason)
	}
	sample := diff.NewTableDiffTask()
	sample.Slicer = slicer.MethodSample
	filtered := &diff.TableDiffTask{}
	filtered.TableFilter = "id IN (SELECT id FROM local_list)"
	origin := &diff.TableDiffTask{TableDiffOptions: diff.TableDiffOptions{AgainstOrigin: "n1"}}
	until := &diff.TableDiffTask{TableDiffOptions: diff.TableDiffOptions{Until: "2026-01-01T00:00:00Z"}}
	for name, task := range map[string]*diff.TableDiffTask{
		"sample slicer": sample, "table filter": filtered, "against origin": origin, "until": until,
	} {
		if narrowSkipReason(task) == "" {
			t.Fatalf("narrowing is not skipped with %s", name)
		}
	}
}

// TestIncompleteError checks the result of a comparison that used the block
// lists: it is complete when the slot was read on every node, and it has
// exit code 3 when another process read the slot on a node.
func TestIncompleteError(t *testing.T) {
	if err := incompleteError(nil); err != nil {
		t.Fatalf("a comparison that read every slot is incomplete: %v", err)
	}
	err := incompleteError([]string{"n1", "n2"})
	var coded *utils.ExitCodeError
	if !errors.As(err, &coded) || coded.Code != utils.ExitIncomplete {
		t.Fatalf("error = %v, want exit code %d", err, utils.ExitIncomplete)
	}
	if !strings.Contains(err.Error(), "n1, n2") {
		t.Fatalf("error %q does not name the nodes", err)
	}
}

// TestNarrowError checks that table-diff stops when the table does not have
// block lists of one build on every node, when the block lists fail the
// structural check, and when another blockmap command is in the way, with
// the exit code of a busy table also when the error is wrapped, and
// compares the whole table after any other problem with the block lists.
func TestNarrowError(t *testing.T) {
	busy := &utils.TableBusyError{Node: "n1", Table: "public.t"}
	for _, e := range []error{busy, fmt.Errorf("node n1: %w", busy)} {
		err := narrowError(e)
		var coded interface{ ExitCode() int }
		if !errors.Is(err, utils.ErrTableBusy) || !errors.As(err, &coded) || coded.ExitCode() != utils.ExitTableBusy {
			t.Fatalf("a busy table gave %v, want a stop with exit code %d", err, utils.ExitTableBusy)
		}
	}
	partial := fmt.Errorf("%w: node n2 has none", blockmap.ErrNotOnAllNodes)
	if err := narrowError(partial); !errors.Is(err, blockmap.ErrNotOnAllNodes) {
		t.Fatalf("block lists on some nodes only gave %v, want a stop", err)
	}
	broken := fmt.Errorf("%w of public.t: node n1 has no block with the open start", blockmap.ErrStructure)
	if err := narrowError(broken); !errors.Is(err, blockmap.ErrStructure) {
		t.Fatalf("a structural error gave %v, want a stop", err)
	}
	for _, e := range []error{
		fmt.Errorf("%w: the nodes have no block list", blockmap.ErrNoBlockList),
		fmt.Errorf("%w: hash version", blockmap.ErrStaleBlockList),
		errors.New("1001 blocks of public.t differ, more than 1000"),
		errors.New("lost connection"),
	} {
		if err := narrowError(e); err != nil {
			t.Fatalf("%v gave %v, want a comparison of the whole table", e, err)
		}
	}
}

// TestBlockmapCheckArgs checks how blockmap check reads its arguments: a
// single argument with a dot is a table of the default cluster, also when a
// cluster has a name with a dot, and a single argument without a dot is a
// cluster.
func TestBlockmapCheckArgs(t *testing.T) {
	t.Cleanup(func() { config.Cfg = nil })
	config.Cfg = &config.Config{DefaultCluster: "def"}
	cases := []struct {
		args           []string
		cluster, table string
	}{
		{nil, "def", ""},
		{[]string{"c1"}, "c1", ""},
		{[]string{"public.t1"}, "def", "public.t1"},
		{[]string{"my.prod"}, "def", "my.prod"},
		{[]string{"my.prod", "public.t1"}, "my.prod", "public.t1"},
	}
	for _, c := range cases {
		cluster, table, err := blockmapCheckArgs(c.args)
		if err != nil {
			t.Fatalf("%v: unexpected error: %v", c.args, err)
		}
		if cluster != c.cluster || table != c.table {
			t.Fatalf("%v: got cluster %q and table %q, want %q and %q", c.args, cluster, table, c.cluster, c.table)
		}
	}
	if _, _, err := blockmapCheckArgs([]string{"c1", "public.t1", "extra"}); err == nil {
		t.Fatalf("expected an error for three arguments")
	}

	config.Cfg = &config.Config{}
	_, _, err := blockmapCheckArgs([]string{"public.t1"})
	if err == nil {
		t.Fatalf("expected an error without a default cluster")
	}
	for _, want := range []string{"public.t1", "<table>", "blockmap check"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %q", err.Error(), want)
		}
	}
}
