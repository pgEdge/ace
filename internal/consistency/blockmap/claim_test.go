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
	"math"
	"testing"

	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/internal/consistency/claim"
)

// TestSessionNameFits checks the longest application_name of a blockmap
// command: teardown-table with the largest OID. PostgreSQL keeps 63 bytes
// of it, and the tag must stay whole, so that a command finds its own
// sessions.
func TestSessionNameFits(t *testing.T) {
	task := &Task{command: "teardown-table"}
	name := task.sessionName(claim.Claim{OID: math.MaxUint32})
	if len(name) > 63 {
		t.Fatalf("application_name %q has %d bytes, more than 63", name, len(name))
	}
	s := claim.ParseSession(queries.ClaimSession{AppName: name})
	if !s.Valid || s.Command != "bmap teardown-table" || s.Claim.OID != math.MaxUint32 || s.Tag != task.tag() {
		t.Fatalf("application_name %q parses to %+v", name, s)
	}
}
