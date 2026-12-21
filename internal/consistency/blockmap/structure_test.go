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

package blockmap

import (
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

// TestStructureStepError checks that a lock that is not free in the lock
// timeout is a busy lock in every step of a change of the structure, so
// that the caller can try again, and that other errors are not.
func TestStructureStepError(t *testing.T) {
	n := &node{nodeState: &nodeState{name: "n1"}}
	busy := structureStepError(n, "add the new blocks", &pgconn.PgError{Code: "55P03"})
	if !errors.Is(busy, errLockBusy) || !strings.Contains(busy.Error(), "node n1: failed to add the new blocks") {
		t.Fatalf("a lock timeout gave %v", busy)
	}
	if err := structureStepError(n, "store the generation", errors.New("other")); errors.Is(err, errLockBusy) {
		t.Fatalf("another error gave %v", err)
	}
}
