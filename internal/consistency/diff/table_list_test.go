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

	"github.com/pgedge/ace/db/queries"
	"github.com/stretchr/testify/assert"
)

// tableSet returns the set of the tables names of the schema public.
func tableSet(names ...string) map[queries.QualifiedName]bool {
	set := make(map[queries.QualifiedName]bool)
	for _, n := range names {
		set[queries.QualifiedName{Schema: "public", Name: n}] = true
	}
	return set
}

// TestSplitTables checks which tables are compared and which are reported as
// missing. n3 gave no list, as a node without the replication set.
func TestSplitTables(t *testing.T) {
	union := tableSet("everywhere", "list_n1", "only_n1", "not_on_n3")
	tables, missing := splitTables(union, []nodeTables{
		{node: "n1", listed: true, inList: tableSet("everywhere", "list_n1", "only_n1", "not_on_n3")},
		{node: "n2", listed: true, inList: tableSet("everywhere", "not_on_n3"), absent: tableSet("only_n1")},
		{node: "n3", absent: tableSet("only_n1", "not_on_n3")},
	})

	assert.Equal(t, []queries.QualifiedName{
		{Schema: "public", Name: "everywhere"},
		{Schema: "public", Name: "list_n1"},
	}, tables)
	assert.Equal(t, []MissingTableInfo{
		// Every node has the table, but only one of the two lists has it,
		// so it is compared and also reported.
		{name: queries.QualifiedName{Schema: "public", Name: "list_n1"}, PresentOn: []string{"n1"}, MissingFrom: []string{"n2"}},
		{name: queries.QualifiedName{Schema: "public", Name: "not_on_n3"}, PresentOn: []string{"n1", "n2"}, MissingFrom: []string{"n3"}},
		{name: queries.QualifiedName{Schema: "public", Name: "only_n1"}, PresentOn: []string{"n1"}, MissingFrom: []string{"n2", "n3"}},
	}, missing)
}

// TestSplitTablesOfDifferentTrees checks a table that is partitioned on n1
// and an ordinary table on n2: no node has all the tables, so none of them is
// compared and each is reported.
func TestSplitTablesOfDifferentTrees(t *testing.T) {
	tables, missing := splitTables(tableSet("t", "t_1", "t_2"), []nodeTables{
		{node: "n1", listed: true, inList: tableSet("t_1", "t_2"), absent: tableSet("t")},
		{node: "n2", listed: true, inList: tableSet("t"), absent: tableSet("t_1", "t_2")},
	})
	assert.Empty(t, tables)
	assert.Len(t, missing, 3)
	assert.Equal(t, MissingTableInfo{name: queries.QualifiedName{Schema: "public", Name: "t"},
		PresentOn: []string{"n2"}, MissingFrom: []string{"n1"}}, missing[0])
}
