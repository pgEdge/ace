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
	"strings"
	"testing"

	"github.com/pgedge/ace/internal/consistency/diff"
	"github.com/pgedge/ace/internal/consistency/slicer"
	utils "github.com/pgedge/ace/pkg/common"
)

// TestNarrowSkipReason checks when the block lists are not used: with
// --against-origin or --until, with the sample slicer and with a table
// filter of the user. A plain comparison uses them.
func TestNarrowSkipReason(t *testing.T) {
	plain := &diff.TableDiffTask{Slicer: slicer.MethodAuto}
	if reason := narrowSkipReason(plain); reason != "" {
		t.Fatalf("a plain comparison is skipped: %s", reason)
	}
	sample := &diff.TableDiffTask{Slicer: slicer.MethodSample}
	filtered := &diff.TableDiffTask{}
	filtered.TableFilter = "id IN (SELECT id FROM local_list)"
	origin := &diff.TableDiffTask{AgainstOrigin: "n1"}
	until := &diff.TableDiffTask{Until: "2026-01-01T00:00:00Z"}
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
