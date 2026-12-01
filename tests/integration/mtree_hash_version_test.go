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
	"github.com/pgedge/ace/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A tree with a hash version newer than this build was written by a newer
// ACE. mtree update and mtree table-diff must refuse it and change nothing:
// recomputing its dirty leaves with an older algorithm would leave hashes of
// two algorithms under the newer version number. A tree with an older version
// was built by an earlier release, which ACE does not upgrade: update and
// diff refuse it too. In both cases mtree build rebuilds the tree with this
// build's algorithm and version.
func TestMtreeRefusesOtherHashVersion(t *testing.T) {
	ctx := context.Background()
	env := newSpockEnv()

	tableName := "mtree_hash_version"
	qualified := fmt.Sprintf("%s.%s", testSchema, tableName)
	safe := pgx.Identifier{testSchema, tableName}.Sanitize()
	pools := []*pgxpool.Pool{env.N1Pool, env.N2Pool}

	for _, pool := range pools {
		_, err := pool.Exec(ctx, "CREATE TABLE IF NOT EXISTS "+safe+" (id INT PRIMARY KEY, name VARCHAR)") // nosemgrep
		require.NoError(t, err)
		_, err = pool.Exec(ctx, "INSERT INTO "+safe+" (id, name) SELECT g, 'user_'||g FROM generate_series(1,1000) g") // nosemgrep
		require.NoError(t, err)
		_, err = pool.Exec(ctx, "ANALYZE "+safe) // nosemgrep
		require.NoError(t, err)
	}
	t.Cleanup(func() {
		for _, pool := range pools {
			execOK(t, ctx, pool, "DROP TABLE IF EXISTS "+safe+" CASCADE") // nosemgrep
		}
	})

	task := env.newMerkleTreeTask(t, qualified, []string{env.ServiceN1, env.ServiceN2})
	task.BlockSize = 100
	task.OverrideBlockSize = true
	require.NoError(t, task.RunChecks(false))
	require.NoError(t, task.MtreeInit())
	t.Cleanup(func() { assert.NoError(t, task.MtreeTeardown()) })
	require.NoError(t, task.BuildMtree())

	aceSchema := config.Cfg.MTree.Schema
	mt := pgx.Identifier{aceSchema, "ace_mtree_" + testSchema + "_" + tableName}.Sanitize()
	meta := pgx.Identifier{aceSchema, "ace_mtree_metadata"}.Sanitize()
	hashVersion := func(pool *pgxpool.Pool) (v int) {
		require.NoError(t, pool.QueryRow(ctx, "SELECT hash_version FROM "+meta+" WHERE schema_name = $1 AND table_name = $2", // nosemgrep
			testSchema, tableName).Scan(&v))
		return
	}
	treeState := func(pool *pgxpool.Pool) (s string) {
		require.NoError(t, pool.QueryRow(ctx, "SELECT string_agg(node_level || ':' || node_position || ':' || encode(node_hash, 'hex') || ':' || dirty, ',' ORDER BY node_level, node_position) FROM "+mt).Scan(&s)) // nosemgrep
		return
	}

	// n2 looks like a newer ACE wrote its tree. One leaf is dirty, so an
	// update without the guard would recompute it.
	newer := queries.CurrentHashVersion + 1
	_, err := env.N2Pool.Exec(ctx, "UPDATE "+meta+" SET hash_version = $1 WHERE schema_name = $2 AND table_name = $3", // nosemgrep
		newer, testSchema, tableName)
	require.NoError(t, err)
	_, err = env.N2Pool.Exec(ctx, "UPDATE "+mt+" SET dirty = true WHERE node_level = 0 AND node_position = 0") // nosemgrep
	require.NoError(t, err)
	before := map[*pgxpool.Pool]string{env.N1Pool: treeState(env.N1Pool), env.N2Pool: treeState(env.N2Pool)}

	err = task.UpdateMtree(false)
	require.Error(t, err, "mtree update must refuse a tree with a newer hash version")
	require.Contains(t, err.Error(), fmt.Sprintf("has hash version %d", newer))
	require.Contains(t, err.Error(), "mtree build")

	err = task.DiffMtree()
	require.Error(t, err, "mtree table-diff must refuse a tree with a newer hash version")
	require.Contains(t, err.Error(), fmt.Sprintf("has hash version %d", newer))

	for pool, state := range before {
		require.Equal(t, state, treeState(pool), "a refused update must not change any tree")
	}
	require.Equal(t, newer, hashVersion(env.N2Pool), "a refused update must keep the version marker")

	// mtree build is the way back: it rewrites every leaf and the version.
	rebuild := func() {
		require.NoError(t, task.BuildMtree())
		for _, pool := range pools {
			require.Equal(t, queries.CurrentHashVersion, hashVersion(pool))
		}
		require.NoError(t, task.UpdateMtree(false))
	}
	rebuild()

	// An older version is a tree of an earlier release. ACE does not upgrade
	// it: update and diff refuse it and change nothing, even a leaf hash
	// of the older algorithm.
	older := queries.CurrentHashVersion - 1
	_, err = env.N2Pool.Exec(ctx, "UPDATE "+meta+" SET hash_version = $1 WHERE schema_name = $2 AND table_name = $3", // nosemgrep
		older, testSchema, tableName)
	require.NoError(t, err)
	_, err = env.N2Pool.Exec(ctx, "UPDATE "+mt+" SET node_hash = decode('deadbeef', 'hex'), dirty = true WHERE node_level = 0 AND node_position = 1") // nosemgrep
	require.NoError(t, err)
	before = map[*pgxpool.Pool]string{env.N1Pool: treeState(env.N1Pool), env.N2Pool: treeState(env.N2Pool)}

	err = task.UpdateMtree(false)
	require.Error(t, err, "mtree update must refuse a tree with an older hash version")
	require.Contains(t, err.Error(), fmt.Sprintf("has hash version %d", older))
	require.Contains(t, err.Error(), "earlier release")
	require.Contains(t, err.Error(), "mtree build")

	err = task.DiffMtree()
	require.Error(t, err, "mtree table-diff must refuse a tree with an older hash version")
	require.Contains(t, err.Error(), fmt.Sprintf("has hash version %d", older))

	for pool, state := range before {
		require.Equal(t, state, treeState(pool), "a refused update must not change any tree")
	}
	require.Equal(t, older, hashVersion(env.N2Pool), "a refused update must keep the version marker")

	rebuild()
	require.Equal(t, treeState(env.N1Pool), treeState(env.N2Pool), "the rebuild must compute every leaf")
}

// TestMtreeRefusesMetadataOfEarlierRelease: a metadata table of an earlier
// release lacks the columns of this ACE. mtree update and mtree build refuse
// it and do not change it. mtree teardown drops every tree listed in it,
// with its key type, and the metadata table itself, so mtree init and mtree
// build after it work.
func TestMtreeRefusesMetadataOfEarlierRelease(t *testing.T) {
	ctx := context.Background()
	env := newSpockEnv()

	tableName := "mtree_old_metadata"
	qualified := fmt.Sprintf("%s.%s", testSchema, tableName)
	safe := pgx.Identifier{testSchema, tableName}.Sanitize()
	pools := []*pgxpool.Pool{env.N1Pool, env.N2Pool}

	for _, pool := range pools {
		_, err := pool.Exec(ctx, "CREATE TABLE IF NOT EXISTS "+safe+" (a INT, b INT, name VARCHAR, PRIMARY KEY (a, b))") // nosemgrep
		require.NoError(t, err)
		_, err = pool.Exec(ctx, "INSERT INTO "+safe+" (a, b, name) SELECT g / 10, g % 10, 'user_'||g FROM generate_series(1,1000) g") // nosemgrep
		require.NoError(t, err)
		_, err = pool.Exec(ctx, "ANALYZE "+safe) // nosemgrep
		require.NoError(t, err)
	}
	t.Cleanup(func() {
		for _, pool := range pools {
			execOK(t, ctx, pool, "DROP TABLE IF EXISTS "+safe+" CASCADE") // nosemgrep
		}
	})

	task := env.newMerkleTreeTask(t, qualified, []string{env.ServiceN1, env.ServiceN2})
	task.BlockSize = 100
	task.OverrideBlockSize = true
	require.NoError(t, task.RunChecks(false))
	require.NoError(t, task.MtreeInit())
	t.Cleanup(func() { assert.NoError(t, task.MtreeTeardown()) })
	require.NoError(t, task.BuildMtree())

	aceSchema := config.Cfg.MTree.Schema
	meta := pgx.Identifier{aceSchema, "ace_mtree_metadata"}.Sanitize()
	tree := pgx.Identifier{aceSchema, "ace_mtree_" + testSchema + "_" + tableName}.Sanitize()
	keyType := pgx.Identifier{aceSchema, testSchema + "_" + tableName + "_key_type"}.Sanitize()
	relExists := func(pool *pgxpool.Pool, name string) (ok bool) {
		require.NoError(t, pool.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", name).Scan(&ok))
		return
	}
	typeExists := func(pool *pgxpool.Pool, name string) (ok bool) {
		require.NoError(t, pool.QueryRow(ctx, "SELECT to_regtype($1) IS NOT NULL", name).Scan(&ok))
		return
	}
	columns := func(pool *pgxpool.Pool) (s string) {
		require.NoError(t, pool.QueryRow(ctx, "SELECT string_agg(attname, ',' ORDER BY attnum) FROM pg_attribute "+
			"WHERE attrelid = $1::regclass AND attnum > 0 AND NOT attisdropped", meta).Scan(&s))
		return
	}
	for _, pool := range pools {
		require.True(t, relExists(pool, tree), "the build must create the tree table")
		require.True(t, typeExists(pool, keyType), "the build must create the key type of a composite key")
	}

	// n2 gets a metadata table of an earlier release, which has no
	// hash_encoding column.
	_, err := env.N2Pool.Exec(ctx, "ALTER TABLE "+meta+" DROP COLUMN hash_encoding") // nosemgrep
	require.NoError(t, err)
	before := columns(env.N2Pool)

	err = task.UpdateMtree(false)
	require.Error(t, err, "mtree update must refuse a metadata table of an earlier release")
	require.Contains(t, err.Error(), "earlier release")
	require.Contains(t, err.Error(), "mtree teardown")

	// The build checks every node before it changes any. n1 comes first and
	// has a current metadata table, so a check node by node would build its
	// tree again: a new tree table with another OID.
	treeOID := func(pool *pgxpool.Pool) (oid uint32) {
		require.NoError(t, pool.QueryRow(ctx, "SELECT $1::regclass::oid", tree).Scan(&oid))
		return
	}
	n1Tree := treeOID(env.N1Pool)

	err = task.BuildMtree()
	require.Error(t, err, "mtree build must refuse a metadata table of an earlier release")
	require.Contains(t, err.Error(), "earlier release")
	require.Equal(t, n1Tree, treeOID(env.N1Pool), "a refused build must not change another node")

	require.Equal(t, before, columns(env.N2Pool), "a refused command must not change the metadata table")

	require.NoError(t, task.MtreeTeardown())
	for _, pool := range pools {
		require.False(t, relExists(pool, meta), "teardown must drop the metadata table")
		require.False(t, relExists(pool, tree), "teardown must drop the tree table")
		require.False(t, typeExists(pool, keyType), "teardown must drop the key type")
	}

	require.NoError(t, task.MtreeInit())
	require.NoError(t, task.BuildMtree())
	require.NoError(t, task.UpdateMtree(false))
}
