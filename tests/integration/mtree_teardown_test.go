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

package integration

import (
	"context"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/internal/consistency/mtree"
	"github.com/pgedge/ace/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// mtree teardown must leave nothing that mtree init and mtree build created:
// no tree table, key type, metadata table, bytea_xor, publication, slot or
// schema. A schema that holds an object ACE did not create stays, with that
// object. A second teardown has nothing to do and succeeds.
func TestMtreeTeardownDropsEverything(t *testing.T) {
	ctx := context.Background()
	env := newSpockEnv()
	pools := []*pgxpool.Pool{env.N1Pool, env.N2Pool}
	aceSchema := config.Cfg.MTree.Schema

	simple := "mtree_teardown_simple"
	composite := "mtree_teardown_composite"
	for _, pool := range pools {
		execOK(t, ctx, pool, "CREATE TABLE IF NOT EXISTS "+pgx.Identifier{testSchema, simple}.Sanitize()+" (id INT PRIMARY KEY, name TEXT)")                  // nosemgrep
		execOK(t, ctx, pool, "CREATE TABLE IF NOT EXISTS "+pgx.Identifier{testSchema, composite}.Sanitize()+" (a INT, b INT, name TEXT, PRIMARY KEY (a, b))") // nosemgrep
		execOK(t, ctx, pool, "INSERT INTO "+pgx.Identifier{testSchema, simple}.Sanitize()+" SELECT g, 'n'||g FROM generate_series(1, 500) g")                 // nosemgrep
		execOK(t, ctx, pool, "INSERT INTO "+pgx.Identifier{testSchema, composite}.Sanitize()+" SELECT g / 10, g % 10, 'n'||g FROM generate_series(1, 500) g") // nosemgrep
	}
	userTable := pgx.Identifier{aceSchema, "mtree_teardown_user_table"}.Sanitize()
	t.Cleanup(func() {
		for _, pool := range pools {
			execOK(t, ctx, pool, "DROP TABLE IF EXISTS "+pgx.Identifier{testSchema, simple}.Sanitize())    // nosemgrep
			execOK(t, ctx, pool, "DROP TABLE IF EXISTS "+pgx.Identifier{testSchema, composite}.Sanitize()) // nosemgrep
			execOK(t, ctx, pool, "DROP TABLE IF EXISTS "+userTable)                                        // nosemgrep
			execOK(t, ctx, pool, "DROP SCHEMA IF EXISTS "+pgx.Identifier{aceSchema}.Sanitize())            // nosemgrep
		}
	})

	newTask := func(table string) *mtree.MerkleTreeTask {
		task := env.newMerkleTreeTask(t, testSchema+"."+table, []string{env.ServiceN1, env.ServiceN2})
		task.BlockSize = 100
		task.OverrideBlockSize = true
		require.NoError(t, task.RunChecks(false))
		return task
	}
	buildBoth := func() *mtree.MerkleTreeTask {
		first := newTask(simple)
		require.NoError(t, first.MtreeInit())
		require.NoError(t, first.BuildMtree())
		require.NoError(t, newTask(composite).BuildMtree())
		return first
	}

	exists := func(pool *pgxpool.Pool, sql string, args ...any) (ok bool) {
		require.NoError(t, pool.QueryRow(ctx, sql, args...).Scan(&ok))
		return
	}
	rel := func(pool *pgxpool.Pool, name string) bool {
		return exists(pool, "SELECT to_regclass($1) IS NOT NULL", pgx.Identifier{aceSchema, name}.Sanitize())
	}
	typ := func(pool *pgxpool.Pool, name string) bool {
		return exists(pool, "SELECT to_regtype($1) IS NOT NULL", pgx.Identifier{aceSchema, name}.Sanitize())
	}
	xor := func(pool *pgxpool.Pool) bool {
		return exists(pool, "SELECT to_regprocedure($1) IS NOT NULL", pgx.Identifier{aceSchema, "bytea_xor"}.Sanitize()+"(bytea, bytea)")
	}
	schema := func(pool *pgxpool.Pool) bool {
		return exists(pool, "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)", aceSchema)
	}
	publication := func(pool *pgxpool.Pool) bool {
		return exists(pool, "SELECT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = $1)", config.Cfg.MTree.CDC.PublicationName)
	}
	slot := func(pool *pgxpool.Pool) bool {
		return exists(pool, "SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)", config.Cfg.MTree.CDC.SlotName)
	}
	treeObjectsGone := func(pool *pgxpool.Pool, name string) {
		for _, table := range []string{simple, composite} {
			require.False(t, rel(pool, "ace_mtree_"+testSchema+"_"+table), "%s: tree table of %s", name, table)
		}
		require.False(t, typ(pool, testSchema+"_"+composite+"_key_type"), "%s: key type", name)
		require.False(t, rel(pool, "ace_mtree_metadata"), "%s: metadata table", name)
		require.False(t, rel(pool, "ace_cdc_metadata"), "%s: CDC metadata table", name)
		require.False(t, xor(pool), "%s: bytea_xor", name)
		require.False(t, publication(pool), "%s: publication", name)
		require.False(t, slot(pool), "%s: replication slot", name)
	}

	// Everything goes, the schema too.
	task := buildBoth()
	for _, pool := range pools {
		require.True(t, rel(pool, "ace_mtree_"+testSchema+"_"+composite))
		require.True(t, typ(pool, testSchema+"_"+composite+"_key_type"), "the build must create the key type of a composite key")
	}
	require.NoError(t, task.MtreeTeardown())
	for i, pool := range pools {
		name := fmt.Sprintf("n%d", i+1)
		treeObjectsGone(pool, name)
		require.False(t, schema(pool), "%s: schema %s", name, aceSchema)
	}
	require.NoError(t, task.MtreeTeardown(), "a second teardown must succeed")

	// A schema with an object that ACE did not create stays, and so does
	// the object.
	task = buildBoth()
	t.Cleanup(func() { assert.NoError(t, task.MtreeTeardown()) })
	for _, pool := range pools {
		execOK(t, ctx, pool, "CREATE TABLE IF NOT EXISTS "+userTable+" (id INT)") // nosemgrep
	}
	require.NoError(t, task.MtreeTeardown())
	for i, pool := range pools {
		name := fmt.Sprintf("n%d", i+1)
		treeObjectsGone(pool, name)
		require.True(t, schema(pool), "%s: a schema with a user object must stay", name)
		require.True(t, rel(pool, "mtree_teardown_user_table"), "%s: the user object must stay", name)
	}
}
