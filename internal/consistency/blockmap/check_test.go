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
)

// ptr returns a pointer to s.
func ptr(s string) *string { return &s }

// start returns a start with the given columns.
func start(cols ...*string) blockStart { return blockStart(cols) }

// TestCheckStructure checks both parts of the structural check: the rules
// of one node and the comparison of the nodes.
func TestCheckStructure(t *testing.T) {
	open2 := start(nil, nil)
	good := []blockStart{open2, start(ptr("1"), ptr("a")), start(ptr("2"), ptr("b"))}
	cases := []struct {
		name string
		a, b []blockStart
		want string
	}{
		{"same lists", good, good, ""},
		{"no blocks", nil, good, "node n1 has no block with the open start"},
		{"no open start", good[1:], good[1:], "node n1 has no block with the open start"},
		{"two open starts", []blockStart{open2, open2}, good, "more than one block with the open start"},
		{"partial NULL", []blockStart{open2, start(ptr("1"), nil)}, good, "only some NULL columns in its start (1, NULL)"},
		{"same start twice on both nodes", append(good[:2:2], good[1:]...), append(good[:2:2], good[1:]...),
			"node n1 has more than one block that starts at (1, a)"},
		{"one more block", good, good[:2], "node n1 has a block that starts at (2, b), and node n2 has none"},
		{"one block less", good[:2], good, "node n2 has a block that starts at (2, b), and node n1 has none"},
		{"other start", good, []blockStart{open2, start(ptr("1"), ptr("a")), start(ptr("3"), ptr("b"))},
			"after the same 2 blocks, the next block starts at (2, b) on node n1 and at (3, b) on node n2"},
	}
	for _, c := range cases {
		err := checkStructure("public.t", []nodeBlocks{{node: "n1", starts: c.a}, {node: "n2", starts: c.b}})
		if c.want == "" {
			if err != nil {
				t.Errorf("%s: got %v, want no error", c.name, err)
			}
			continue
		}
		if !errors.Is(err, ErrStructure) || !strings.Contains(err.Error(), c.want) ||
			!strings.Contains(err.Error(), "blockmap build public.t") {
			t.Errorf("%s: got %v, want a structural error with %q", c.name, err, c.want)
		}
	}
}
