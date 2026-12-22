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

package scheduler

import (
	"testing"

	"github.com/pgedge/ace/pkg/config"
)

func TestJobBlockSize(t *testing.T) {
	tests := []struct {
		name          string
		diffBlockSize int
		args          map[string]any
		want          int
	}{
		{name: "nothing set", want: config.DefaultBlockSize},
		{name: "diff_block_size", diffBlockSize: 5000, want: 5000},
		{name: "block_size", args: map[string]any{"block_size": 700}, want: 700},
		{name: "block_size has priority", diffBlockSize: 5000, args: map[string]any{"block_size": 700}, want: 700},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := &config.Config{TableDiff: config.DiffConfig{DiffBlockSize: tt.diffBlockSize}}
			if got := jobBlockSize(cfg, config.JobDef{Args: tt.args}); got != tt.want {
				t.Errorf("block size = %d, want %d", got, tt.want)
			}
		})
	}
}
