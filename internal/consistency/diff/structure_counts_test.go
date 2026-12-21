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

package diff

import (
	"testing"

	"github.com/pgedge/ace/internal/consistency/schema"
	utils "github.com/pgedge/ace/pkg/common"
)

// TestCountStructureObjects: the findings of one table count it once,
// whatever name they print, and a type with a finding counts as one more
// object.
func TestCountStructureObjects(t *testing.T) {
	divs := []schema.Divergence{
		// A table absent on both nodes of a pair prints its raw name, and
		// the same table prints its quoted name in another pair.
		{Object: "public.Orders", Kind: "table", Table: "Orders"},
		{Object: `public."Orders"`, Kind: "table", Table: "Orders"},
		{Object: `public."Orders".qty`, Kind: "column", Table: "Orders"},
		{Object: "public.mood", Kind: "enum"},
		{Object: "public.mood", Kind: "enum"},
	}
	s := utils.NewRunSummary("schema-diff", "public")
	countStructureObjects(s, []string{"Orders", "items"}, divs)

	want := utils.RunCounts{Compared: 3, Different: 2, Identical: 1}
	if s.Counts != want {
		t.Fatalf("counts = %+v, want %+v", s.Counts, want)
	}
}

// TestCountStructureObjectsDatabaseOnce: a locale finding prints the names
// of the two databases of its pair, and the database still counts as one
// object.
func TestCountStructureObjectsDatabaseOnce(t *testing.T) {
	divs := []schema.Divergence{
		{Object: "db1/db3", Kind: "database", Property: "lc_collate"},
		{Object: "db2/db3", Kind: "database", Property: "lc_collate"},
	}
	s := utils.NewRunSummary("schema-diff", "public")
	countStructureObjects(s, []string{"orders"}, divs)

	want := utils.RunCounts{Compared: 2, Different: 1, Identical: 1}
	if s.Counts != want {
		t.Fatalf("counts = %+v, want %+v", s.Counts, want)
	}
}
