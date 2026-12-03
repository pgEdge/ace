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

package claim

import (
	"testing"
	"time"

	"github.com/pgedge/ace/db/queries"
)

// TestClaimText checks that a claim and its text convert both ways, and
// that a text of another form is not a claim.
func TestClaimText(t *testing.T) {
	for _, tc := range []struct {
		c    Claim
		text string
	}{
		{Claim{}, "-"},
		{Claim{All: true}, "w*"},
		{Claim{OID: 16384}, "w16384"},
		{Claim{OID: 16384, Read: true}, "r16384"},
		{Claim{OID: 4294967295, All: true}, "w4294967295*"},
	} {
		if got := tc.c.String(); got != tc.text {
			t.Errorf("%+v: String() = %q, want %q", tc.c, got, tc.text)
		}
		back, ok := Parse(tc.text)
		if !ok || back != tc.c {
			t.Errorf("Parse(%q) = %+v, %v; want %+v", tc.text, back, ok, tc.c)
		}
	}
	for _, bad := range []string{"", "w", "16384", "x1", "w0", "w12x", "w**", "w4294967296", "-1"} {
		if _, ok := Parse(bad); ok {
			t.Errorf("Parse(%q) accepts a bad claim", bad)
		}
	}
}

// TestSameTable checks that two claims on one table conflict when at least
// one of them can change it.
func TestSameTable(t *testing.T) {
	w := Claim{OID: 5}
	r := Claim{OID: 5, Read: true}
	for _, tc := range []struct {
		a, b Claim
		want bool
	}{
		{w, w, true},
		{w, r, true},
		{r, w, true},
		{r, r, false},
		{w, Claim{OID: 6}, false},
		{Claim{All: true}, Claim{All: true}, false},
		{Claim{}, Claim{}, false},
	} {
		if got := tc.a.SameTable(tc.b); got != tc.want {
			t.Errorf("%v.SameTable(%v) = %v, want %v", tc.a, tc.b, got, tc.want)
		}
	}
}

// TestSession checks the application_name of a claim: its length, how it
// reads back, the holder that it describes, and names of another form.
func TestSession(t *testing.T) {
	tag := NewTag()
	if tag == NewTag() || len(tag) != 24 {
		t.Fatalf("bad tag %q", tag)
	}
	c := Claim{OID: 4294967295, All: true}
	name := Name("mtree teardown-table", c, tag)
	if len(name) > 63 {
		t.Fatalf("Name = %q is longer than 63 bytes", name)
	}
	start := time.Unix(1700000000, 0)
	s := ParseSession(queries.ClaimSession{PID: 7, AppName: name, ClientAddr: "10.0.0.1", BackendStart: start})
	if !s.Valid || s.Command != "mtree teardown-table" || s.Claim != c || s.Tag != tag {
		t.Fatalf("ParseSession(%q) = %+v", name, s)
	}
	h := s.Holder()
	if h.Command != "mtree teardown-table" || h.BackendPID != 7 || h.Host != "10.0.0.1" || !h.StartedAt.Equal(start) {
		t.Fatalf("Holder() = %+v", h)
	}
	if s := ParseSession(queries.ClaimSession{AppName: Name("table-repair", Claim{OID: 9, Read: true}, tag)}); !s.Valid || s.Command != "table-repair" {
		t.Fatalf("one-word command: %+v", s)
	}
	for _, name := range []string{"ace mtree build starting", "ace mtree update 16384 other", "ace mtree"} {
		s := ParseSession(queries.ClaimSession{PID: 8, AppName: name})
		if s.Valid || !s.Claim.None() {
			t.Errorf("a name of another form %q: %+v", name, s)
		}
	}
	if s := ParseSession(queries.ClaimSession{AppName: "ace mtree build starting"}); s.Command != "mtree build" {
		t.Errorf("command of a name of another form: %q", s.Command)
	}
}
