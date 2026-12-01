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
	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/internal/consistency/mtree"
	"github.com/pgedge/ace/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMtreeTeardownDropsEverything checks the schema of ACE. mtree init
// creates it, marks it with a comment and gives no privileges on it to other
// roles. mtree teardown drops the publication, the slot and the schema with
// CASCADE, so nothing that init and build created is left, and neither is an
// object that someone else put in the schema. A second teardown has nothing
// to do and succeeds. ACE does not use, and does not drop, a schema that
// mtree init did not create.
func TestMtreeTeardownDropsEverything(t *testing.T) {
	ctx := context.Background()
	env := newSpockEnv()
	pools := []*pgxpool.Pool{env.N1Pool, env.N2Pool}
	aceSchema := config.Cfg.MTree.Schema
	schemaName := pgx.Identifier{aceSchema}.Sanitize()

	simple := "mtree_teardown_simple"
	composite := "mtree_teardown_composite"
	for _, pool := range pools {
		execOK(t, ctx, pool, "CREATE TABLE IF NOT EXISTS "+pgx.Identifier{testSchema, simple}.Sanitize()+" (id INT PRIMARY KEY, name TEXT)")                  // nosemgrep
		execOK(t, ctx, pool, "CREATE TABLE IF NOT EXISTS "+pgx.Identifier{testSchema, composite}.Sanitize()+" (a INT, b INT, name TEXT, PRIMARY KEY (a, b))") // nosemgrep
		execOK(t, ctx, pool, "INSERT INTO "+pgx.Identifier{testSchema, simple}.Sanitize()+" SELECT g, 'n'||g FROM generate_series(1, 500) g")                 // nosemgrep
		execOK(t, ctx, pool, "INSERT INTO "+pgx.Identifier{testSchema, composite}.Sanitize()+" SELECT g / 10, g % 10, 'n'||g FROM generate_series(1, 500) g") // nosemgrep
	}
	t.Cleanup(func() {
		for _, pool := range pools {
			execOK(t, ctx, pool, "DROP TABLE IF EXISTS "+pgx.Identifier{testSchema, simple}.Sanitize())    // nosemgrep
			execOK(t, ctx, pool, "DROP TABLE IF EXISTS "+pgx.Identifier{testSchema, composite}.Sanitize()) // nosemgrep
			execOK(t, ctx, pool, "DROP SCHEMA IF EXISTS "+schemaName+" CASCADE")                           // nosemgrep
		}
	})

	// Default privileges of the role of ACE that give another role
	// privileges on every new schema must not open the schema of ACE.
	const appRole = "mtree_teardown_app"
	for _, pool := range pools {
		execOK(t, ctx, pool, "DO $$BEGIN CREATE ROLE "+appRole+"; EXCEPTION WHEN duplicate_object THEN NULL; END$$") // nosemgrep
		execOK(t, ctx, pool, "ALTER DEFAULT PRIVILEGES GRANT ALL ON SCHEMAS TO "+appRole)                            // nosemgrep
	}
	t.Cleanup(func() {
		for _, pool := range pools {
			execOK(t, ctx, pool, "ALTER DEFAULT PRIVILEGES REVOKE ALL ON SCHEMAS FROM "+appRole) // nosemgrep
			execOK(t, ctx, pool, "DROP ROLE IF EXISTS "+appRole)                                 // nosemgrep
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
	comment := func(pool *pgxpool.Pool) (c string) {
		require.NoError(t, pool.QueryRow(ctx, "SELECT coalesce(obj_description($1::regnamespace, 'pg_namespace'), '')", schemaName).Scan(&c))
		return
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
		require.False(t, schema(pool), "%s: schema %s", name, aceSchema)
	}

	// init marks the schema and closes it to other roles. Teardown drops
	// everything, also an object in the schema that ACE did not create.
	task := buildBoth()
	t.Cleanup(func() { assert.NoError(t, task.MtreeTeardown()) })
	for i, pool := range pools {
		name := fmt.Sprintf("n%d", i+1)
		require.Equal(t, queries.AceSchemaComment, comment(pool), "%s: init must mark the schema", name)
		require.False(t, exists(pool, "SELECT has_schema_privilege('public', $1, 'USAGE')", aceSchema), "%s: PUBLIC must not use the schema", name)
		require.False(t, exists(pool, "SELECT has_schema_privilege('public', $1, 'CREATE')", aceSchema), "%s: PUBLIC must not create in the schema", name)
		require.True(t, exists(pool, "SELECT nspowner = current_user::regrole FROM pg_namespace WHERE nspname = $1", aceSchema),
			"%s: the test role must be the role of ACE, or the default privileges above test nothing", name)
		require.False(t, exists(pool, "SELECT has_schema_privilege($1, $2, 'USAGE')", appRole, aceSchema), "%s: default privileges must not open the schema", name)
		require.False(t, exists(pool, "SELECT has_schema_privilege($1, $2, 'CREATE')", appRole, aceSchema), "%s: default privileges must not open the schema", name)
		require.True(t, rel(pool, "ace_mtree_"+testSchema+"_"+composite))
		require.True(t, typ(pool, testSchema+"_"+composite+"_key_type"), "%s: the build must create the key type of a composite key", name)
		execOK(t, ctx, pool, "CREATE TABLE "+pgx.Identifier{aceSchema, "mtree_teardown_user_table"}.Sanitize()+" (id INT)") // nosemgrep
	}
	require.NoError(t, task.MtreeTeardown())
	for i, pool := range pools {
		treeObjectsGone(pool, fmt.Sprintf("n%d", i+1))
	}
	require.NoError(t, task.MtreeTeardown(), "a second teardown must succeed")

	// A schema that mtree init did not create. Build and teardown refuse it
	// before they change that node, and init refuses it too.
	task = buildBoth()
	execOK(t, ctx, env.N2Pool, "COMMENT ON SCHEMA "+schemaName+" IS NULL") // nosemgrep
	err := task.BuildMtree()
	require.ErrorIs(t, err, mtree.ErrForeignSchema, "build must refuse a schema that init did not create")
	err = task.MtreeTeardown()
	require.ErrorIs(t, err, mtree.ErrForeignSchema, "teardown must refuse a schema that init did not create")
	require.Contains(t, err.Error(), "mtree init page", "the error must point to the steps to remove the objects")
	require.NotContains(t, err.Error(), "DROP SCHEMA", "the error must not tell to drop a schema that can be shared")
	require.True(t, schema(env.N2Pool), "n2: a refused teardown must keep the schema")
	require.True(t, rel(env.N2Pool, "ace_mtree_"+testSchema+"_"+simple), "n2: a refused teardown must keep the trees")
	require.True(t, publication(env.N2Pool), "n2: a refused teardown must keep the publication")
	require.True(t, slot(env.N2Pool), "n2: a refused teardown must keep the slot")
	require.ErrorIs(t, task.MtreeInit(), mtree.ErrForeignSchema, "init must refuse a schema that it did not create")

	execOK(t, ctx, env.N2Pool, "COMMENT ON SCHEMA "+schemaName+" IS '"+queries.AceSchemaComment+"'") // nosemgrep
	require.NoError(t, task.MtreeTeardown())
	for i, pool := range pools {
		treeObjectsGone(pool, fmt.Sprintf("n%d", i+1))
	}

	// A schema that exists before init, for example from an earlier release.
	for _, pool := range pools {
		execOK(t, ctx, pool, "CREATE SCHEMA "+schemaName) // nosemgrep
	}
	require.ErrorIs(t, newTask(simple).MtreeInit(), mtree.ErrForeignSchema, "init must refuse a schema that exists")
	require.ErrorIs(t, task.MtreeTeardown(), mtree.ErrForeignSchema)
	for _, pool := range pools {
		require.True(t, schema(pool), "a schema that init did not create must stay")
		execOK(t, ctx, pool, "DROP SCHEMA "+schemaName) // nosemgrep
	}

	// The task reads the schema name once. When the configuration names
	// another schema later, teardown still checks and drops the schema of
	// the task, and the other schema stays.
	task = buildBoth()
	other := "mtree_teardown_other"
	for _, pool := range pools {
		execOK(t, ctx, pool, "CREATE SCHEMA "+pgx.Identifier{other}.Sanitize())                         // nosemgrep
		execOK(t, ctx, pool, "CREATE TABLE "+pgx.Identifier{other, "user_data"}.Sanitize()+" (id INT)") // nosemgrep
	}
	t.Cleanup(func() {
		config.Cfg.MTree.Schema = aceSchema
		for _, pool := range pools {
			execOK(t, ctx, pool, "DROP SCHEMA IF EXISTS "+pgx.Identifier{other}.Sanitize()+" CASCADE") // nosemgrep
		}
	})
	config.Cfg.MTree.Schema = other
	err = task.MtreeTeardown()
	config.Cfg.MTree.Schema = aceSchema
	require.NoError(t, err, "teardown must use the schema that the task read")
	for i, pool := range pools {
		name := fmt.Sprintf("n%d", i+1)
		treeObjectsGone(pool, name)
		require.True(t, exists(pool, "SELECT to_regclass($1) IS NOT NULL", pgx.Identifier{other, "user_data"}.Sanitize()), "%s: the other schema must stay", name)
	}
}
