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
	"fmt"
	"slices"
	"strconv"
	"testing"

	"github.com/pgedge/ace/internal/consistency/blockmap"
	"github.com/pgedge/ace/internal/consistency/diff"
	"github.com/pgedge/ace/pkg/config"
	"github.com/urfave/cli/v3"
)

// TestBlockSizeFlagDefault checks the default of --block-size in every
// command that has this flag.
func TestBlockSizeFlagDefault(t *testing.T) {
	want := strconv.Itoa(config.DefaultBlockSize)
	var found []string

	var walk func(cmd *cli.Command, path string)
	walk = func(cmd *cli.Command, path string) {
		for _, f := range cmd.Flags {
			if !slices.Contains(f.Names(), "block-size") {
				continue
			}
			found = append(found, path)
			if got := fmt.Sprint(f.Get()); got != want {
				t.Errorf("%s: default of --block-size = %s, want %s", path, got, want)
			}
		}
		for _, sub := range cmd.Commands {
			walk(sub, path+" "+sub.Name)
		}
	}
	walk(SetupCLI("test"), "ace")

	for _, path := range []string{
		"ace table-diff", "ace schema-diff", "ace repset-diff",
		"ace blockmap build", "ace mtree build",
	} {
		if !slices.Contains(found, path) {
			t.Errorf("%s has no --block-size flag; found it in %v", path, found)
		}
	}
}

func TestNewTaskBlockSize(t *testing.T) {
	for name, got := range map[string]int{
		"table-diff":  diff.NewTableDiffTask().BlockSize,
		"schema-diff": diff.NewSchemaDiffTask().BlockSize,
		"repset-diff": diff.NewRepsetDiffTask().BlockSize,
		"blockmap":    blockmap.NewTask().BlockSize,
	} {
		if got != config.DefaultBlockSize {
			t.Errorf("%s: block size of a new task = %d, want %d", name, got, config.DefaultBlockSize)
		}
	}
}
