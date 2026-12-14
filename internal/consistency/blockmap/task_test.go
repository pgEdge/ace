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

	"github.com/pgedge/ace/pkg/config"
)

// TestCheckNames checks that blockmap accepts the default names and a name
// of 63 bytes, and refuses a longer name and a slot name that PostgreSQL
// would fold or refuse.
func TestCheckNames(t *testing.T) {
	prev := config.Get()
	t.Cleanup(func() { config.Set(prev) })

	cases := []struct {
		name  string
		edit  func(c *config.Config)
		valid bool
	}{
		{"defaults", func(c *config.Config) {}, true},
		{"63 bytes", func(c *config.Config) { c.BlockMap.PublicationName = strings.Repeat("p", 63) }, true},
		{"64 bytes", func(c *config.Config) { c.BlockMap.PublicationName = strings.Repeat("p", 64) }, false},
		{"long schema", func(c *config.Config) { c.BlockMap.Schema = strings.Repeat("n", 64) }, false},
		{"long slot", func(c *config.Config) { c.BlockMap.SlotName = strings.Repeat("s", 70) }, false},
		{"upper case slot", func(c *config.Config) { c.BlockMap.SlotName = "Ace_Bm" }, false},
		{"slot with a dash", func(c *config.Config) { c.BlockMap.SlotName = "ace-bm" }, false},
		{"lower case slot", func(c *config.Config) { c.BlockMap.SlotName = "ace_bm_2" }, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := &config.Config{}
			tc.edit(c)
			config.Set(c)
			err := checkNames()
			if tc.valid && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !tc.valid && err == nil {
				t.Fatal("expected an error")
			}
		})
	}
}

// TestPartialError checks the error of a command that stopped at a node:
// it names the nodes that are surely changed, says that the node where it
// stopped may be changed when that is not sure, and keeps the cause.
func TestPartialError(t *testing.T) {
	task := &Task{command: "build"}
	cause := errors.New("node n2: lost connection")
	cases := []struct {
		name    string
		done    []string
		node    string
		changed string
		maybe   bool
	}{
		{"error on the first node", nil, "n1", "", true},
		{"error on a middle node", []string{"n1"}, "n2", "n1", true},
		{"error after the change of a middle node", []string{"n1"}, "n1", "n1", false},
		{"error after the change of the last node", []string{"n1", "n2"}, "n2", "n1, n2", false},
	}
	for _, c := range cases {
		err := task.partialError(c.done, c.node, cause)
		msg := err.Error()
		if !errors.Is(err, cause) {
			t.Errorf("%s: got %v, want the cause", c.name, err)
		}
		if strings.Contains(msg, "it changed node(s) "+c.changed) != (c.changed != "") {
			t.Errorf("%s: got %q, want changed node(s) %q", c.name, msg, c.changed)
		}
		if strings.Contains(msg, "node "+c.node+" may or may not be changed") != c.maybe {
			t.Errorf("%s: got %q, want the doubt about node %s: %v", c.name, msg, c.node, c.maybe)
		}
		if !strings.Contains(msg, "stopped at node "+c.node) || !strings.Contains(msg, "run blockmap build again") {
			t.Errorf("%s: got %q", c.name, msg)
		}
	}
}

// TestChangesStructure checks which commands must change every node.
func TestChangesStructure(t *testing.T) {
	for _, c := range []string{"init", "teardown", "build", "teardown-table"} {
		if !(&Task{command: c}).changesStructure() {
			t.Fatalf("%s must change every node", c)
		}
	}
	for _, c := range []string{"listen", "update", "table-diff"} {
		if (&Task{command: c}).changesStructure() {
			t.Fatalf("%s must not need every node", c)
		}
	}
}
