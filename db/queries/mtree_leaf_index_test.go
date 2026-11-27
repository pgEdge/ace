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

package queries

import (
	"strings"
	"testing"
)

// The CDC lookup reads the leaves in the order of the leaf index, so that
// the index gives the leaf of a key with one probe. The two must agree.
func TestLeafLookupFollowsLeafIndex(t *testing.T) {
	ddl, err := MtreeLeafIndexDDL(`"ace"."ace_mtree_public_t"`)
	if err != nil {
		t.Fatalf("render index: %v", err)
	}
	if want := `CREATE INDEX ON "ace"."ace_mtree_public_t" (range_start, node_position) WHERE node_level = 0`; ddl != want {
		t.Errorf("leaf index DDL:\n got %s\nwant %s", ddl, want)
	}

	simple := map[string]any{
		"KeyValue":   "k.k1::integer",
		"KeyColumns": "k1",
		"Arrays":     "$1::text[], $2::text[]",
	}
	for _, tc := range []struct {
		composite bool
		data      map[string]any
	}{{false, simple}, {true, updateCountersData}} {
		composite := tc.composite
		data := map[string]any{"MtreeTable": `"ace"."ace_mtree_public_t"`}
		for k, v := range tc.data {
			data[k] = v
		}
		sql, err := RenderSQL(SQLTemplates.UpdateMtreeCounters, data)
		if err != nil {
			t.Fatalf("render: %v", err)
		}
		from := strings.Index(sql, "blocks_to_update AS (")
		if from < 0 {
			t.Fatalf("composite=%v: no lookup of the leaves:\n%s", composite, sql)
		}
		lookup := sql[from:]
		for _, want := range []string{
			"WHERE mt.node_level = 0",
			"AND mt.range_start <= p.pkey\n",
			"ORDER BY mt.range_start DESC, mt.node_position DESC",
		} {
			if !strings.Contains(lookup, want) {
				t.Errorf("composite=%v: lookup does not contain %q:\n%s", composite, want, sql)
			}
		}
		// An OR with the key condition keeps the planner from using the key
		// as an index bound, and a COLLATE keeps it from the leaf index.
		for _, bad := range []string{"OR p.pkey", "node_position = 0 OR", "COLLATE"} {
			if strings.Contains(lookup, bad) {
				t.Errorf("composite=%v: the lookup has %q:\n%s", composite, bad, sql)
			}
		}
	}
}
