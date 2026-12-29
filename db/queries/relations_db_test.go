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
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

// TestGetRelationTrees reads several trees with one query. It needs a
// PostgreSQL server: set ACE_TEST_DSN to a connection string of a role that
// can create a schema.
func TestGetRelationTrees(t *testing.T) {
	dsn := os.Getenv("ACE_TEST_DSN")
	if dsn == "" {
		t.Skip("ACE_TEST_DSN is not set")
	}
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, dsn)
	require.NoError(t, err)
	defer conn.Close(ctx)
	_, err = conn.Exec(ctx, `
		DROP SCHEMA IF EXISTS ace_trees, ace_trees2 CASCADE;
		CREATE SCHEMA ace_trees;
		CREATE SCHEMA ace_trees2;
		CREATE TABLE ace_trees.plain (id int PRIMARY KEY);
		CREATE TABLE ace_trees.p (id int, r int, PRIMARY KEY (id, r)) PARTITION BY RANGE (id);
		CREATE TABLE ace_trees.p_1 PARTITION OF ace_trees.p FOR VALUES FROM (0) TO (10);
		CREATE TABLE ace_trees.p_2 PARTITION OF ace_trees.p FOR VALUES FROM (10) TO (20) PARTITION BY RANGE (r);
		CREATE TABLE ace_trees2.p_2a PARTITION OF ace_trees.p_2 DEFAULT;
		CREATE TABLE ace_trees."Odd.Parent" (id int PRIMARY KEY);
		CREATE TABLE ace_trees.child () INHERITS (ace_trees."Odd.Parent");
		CREATE TABLE ace_trees.grandchild () INHERITS (ace_trees.child, ace_trees."Odd.Parent");
		CREATE TEMP TABLE ace_temp_child () INHERITS (ace_trees."Odd.Parent");`)
	require.NoError(t, err)
	defer func() {
		_, err := conn.Exec(ctx, `DROP SCHEMA ace_trees, ace_trees2 CASCADE`)
		require.NoError(t, err)
	}()

	trees, err := GetRelationTrees(ctx, conn, []QualifiedName{
		{"ace_trees", "p"}, {"ace_trees", "missing"}, {"ace_trees", "Odd.Parent"}, {"ace_trees", "plain"}, {"ace_trees", "p_2"},
	})
	require.NoError(t, err)
	require.Len(t, trees, 5)
	require.Nil(t, trees[1])
	for i, want := range map[int][]string{
		0: {"ace_trees.p_1", "ace_trees2.p_2a"},
		2: {"ace_trees.Odd.Parent", "ace_trees.child", "ace_trees.grandchild"},
		3: {"ace_trees.plain"},
		4: {"ace_trees2.p_2a"},
	} {
		var got []string
		for _, l := range trees[i].HeapLeaves() {
			got = append(got, l.Qualified())
		}
		require.Equal(t, want, got)
	}

	none, err := GetRelationTrees(ctx, conn, nil)
	require.NoError(t, err)
	require.Empty(t, none)
}
