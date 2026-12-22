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

package server

import (
	"testing"

	"github.com/pgedge/ace/pkg/config"
)

func TestResolveBlockSize(t *testing.T) {
	s := &APIServer{}
	unset := &config.Config{}
	set := &config.Config{TableDiff: config.DiffConfig{DiffBlockSize: 5000}}

	tests := []struct {
		name      string
		cfg       *config.Config
		requested int
		want      int
	}{
		{"no configuration", nil, 0, config.DefaultBlockSize},
		{"nothing set", unset, 0, config.DefaultBlockSize},
		{"diff_block_size", set, 0, 5000},
		{"block_size has priority", set, 700, 700},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := s.resolveBlockSize(tt.cfg, tt.requested); got != tt.want {
				t.Errorf("block size = %d, want %d", got, tt.want)
			}
		})
	}

	if got := s.resolveMtreeBlockSize(0); got != config.DefaultBlockSize {
		t.Errorf("block size of mtree build = %d, want %d", got, config.DefaultBlockSize)
	}
}
