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
	"testing"

	"github.com/pgedge/ace/db/queries"
)

// TestSessionNameFits checks the longest application_name of a blockmap
// command: teardown-table with the longest claim. PostgreSQL keeps 63 bytes
// of it, and the tag must stay whole, so that a command finds its own
// sessions.
func TestSessionNameFits(t *testing.T) {
	task := &Task{command: "teardown-table"}
	c := makeClaim(claimLetters)
	name := task.sessionName(c)
	if len(name) > 63 {
		t.Fatalf("application_name %q has %d bytes, more than 63", name, len(name))
	}
	s := parseSession(queries.ClaimSession{AppName: name})
	if s.command != "teardown-table" || s.claim != c || s.tag != task.tag() {
		t.Fatalf("application_name %q parses to %+v", name, s)
	}
}

// TestClaimConflicts checks the rule: two claims conflict when one of them
// has x, or when they have a common letter.
func TestClaimConflicts(t *testing.T) {
	cases := []struct {
		a, b string
		want bool
	}{
		{"-", "-", false},
		{"x", "-", true},
		{"-", "x", true},
		{"s", "s", true},
		{"s", "b", false},
		{"b", "b", true},
		{"bu", "u", true},
		{"b", "u", false},
		{"bs", "us", true},
		{"bs", "u", false},
	}
	for _, c := range cases {
		a, ok := parseClaim(c.a)
		if !ok {
			t.Fatalf("claim %q does not parse", c.a)
		}
		b, ok := parseClaim(c.b)
		if !ok {
			t.Fatalf("claim %q does not parse", c.b)
		}
		if got := conflicts(a, b); got != c.want {
			t.Errorf("conflicts(%q, %q) = %v, want %v", c.a, c.b, got, c.want)
		}
	}
}

// TestUnknownClaimConflicts checks that a session of blockmap whose
// application_name has another form, such as a claim of an older version,
// conflicts with every claim.
func TestUnknownClaimConflicts(t *testing.T) {
	for _, name := range []string{"ace bmap listen w* 0123456789ab", "ace bmap build", "ace bmap update ss tag"} {
		s := parseSession(queries.ClaimSession{AppName: name})
		if s.tag != "" || !conflicts("", s.claim) {
			t.Errorf("session %q parses to %+v and must conflict with every claim", name, s)
		}
	}
}
