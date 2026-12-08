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

package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const reloadBase = `
mtree:
  schema: "pgedge_ace"
  cdc:
    slot_name: "ace_mtree_slot"
    publication_name: "ace_mtree_pub"
    cdc_processing_timeout: 30
    spool_dir: "/var/lib/ace/spool"
`

// TestReloadKeepsStoredNames checks that a reload keeps the names of the
// schema, the publication, the slot and the spool directory of ACE: a task
// that runs during the reload uses one name for all its statements. Other
// settings can change.
func TestReloadKeepsStoredNames(t *testing.T) {
	oldCfg, oldPath := Get(), CfgPath
	t.Cleanup(func() {
		Set(oldCfg)
		cfgMu.Lock()
		CfgPath = oldPath
		cfgMu.Unlock()
	})

	path := filepath.Join(t.TempDir(), "ace.yaml")
	write := func(text string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(reloadBase)
	if err := Init(path); err != nil {
		t.Fatal(err)
	}

	write(strings.Replace(reloadBase, "cdc_processing_timeout: 30", "cdc_processing_timeout: 60", 1))
	c, err := Reload()
	if err != nil {
		t.Fatalf("a reload that keeps the names must work: %v", err)
	}
	if c.MTree.CDC.CDCProcessingTimeout != 60 {
		t.Fatalf("other settings must change, got %d", c.MTree.CDC.CDCProcessingTimeout)
	}

	for _, tc := range []struct{ key, from, to string }{
		{"mtree.schema", `schema: "pgedge_ace"`, `schema: "other"`},
		{"mtree.cdc.publication_name", `publication_name: "ace_mtree_pub"`, `publication_name: "other_pub"`},
		{"mtree.cdc.slot_name", `slot_name: "ace_mtree_slot"`, `slot_name: "other_slot"`},
		{"mtree.cdc.spool_dir", `spool_dir: "/var/lib/ace/spool"`, `spool_dir: "/srv/ace/spool"`},
	} {
		write(strings.Replace(reloadBase, tc.from, tc.to, 1))
		if _, err := Reload(); err == nil || !strings.Contains(err.Error(), tc.key) {
			t.Fatalf("a reload that changes %s must fail, got %v", tc.key, err)
		}
	}
}
