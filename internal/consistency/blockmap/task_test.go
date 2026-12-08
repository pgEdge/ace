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
