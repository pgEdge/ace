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
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/internal/consistency/blockmap"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/types"
	"github.com/stretchr/testify/require"
)

// newTestBlockmapTask returns a blockmap task for the test cluster, on nodes
// or, if it is empty, on every node.
func newTestBlockmapTask(nodes []string) *blockmap.Task {
	env := newSpockEnv()
	task := blockmap.NewTask()
	task.ClusterName = env.ClusterName
	task.DBName = env.DBName
	if len(nodes) > 0 {
		task.Nodes = strings.Join(nodes, ",")
	}
	return task
}

// blockmapObjects returns whether the schema, the publication, the
// replication slot and the metadata row of blockmap exist on a node.
func blockmapObjects(t *testing.T, pool *pgxpool.Pool) (schema, publication, slot, metadata bool) {
	t.Helper()
	ctx := context.Background()
	cfg := config.Get().BlockMap
	require.NoError(t, pool.QueryRow(ctx,
		"SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)", cfg.SchemaName()).Scan(&schema))
	require.NoError(t, pool.QueryRow(ctx,
		"SELECT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = $1)", cfg.Publication()).Scan(&publication))
	require.NoError(t, pool.QueryRow(ctx,
		"SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)", cfg.Slot()).Scan(&slot))
	if schema {
		require.NoError(t, pool.QueryRow(ctx,
			"SELECT EXISTS (SELECT 1 FROM "+cfg.SchemaName()+".ace_cdc_metadata WHERE publication_name = $1 AND slot_name = $2)",
			cfg.Publication(), cfg.Slot()).Scan(&metadata))
	}
	return schema, publication, slot, metadata
}

// TestBlockmapInitTeardown runs init and teardown on two nodes. A second
// init and a teardown without --force while another blockmap command runs
// must change no node; a teardown of nodes without blockmap does nothing.
func TestBlockmapInitTeardown(t *testing.T) {
	pools := []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool}
	task := newTestBlockmapTask([]string{serviceN1, serviceN2})
	t.Cleanup(func() {
		cleanup := newTestBlockmapTask([]string{serviceN1, serviceN2})
		cleanup.Force = true
		if err := cleanup.Teardown(); err != nil {
			t.Errorf("blockmap teardown in cleanup failed: %v", err)
		}
	})

	require.NoError(t, task.Init())
	for _, pool := range pools {
		schema, publication, slot, metadata := blockmapObjects(t, pool)
		require.True(t, schema && publication && slot && metadata,
			"after init: schema=%v publication=%v slot=%v metadata=%v", schema, publication, slot, metadata)
	}

	// A second init changes nothing.
	err := newTestBlockmapTask([]string{serviceN1, serviceN2}).Init()
	require.ErrorIs(t, err, blockmap.ErrAlreadyInitialised)

	// Without --force, a session of another blockmap command stops
	// teardown before it changes a node.
	ctx := context.Background()
	other, err := pgCluster.Node2Pool.Acquire(ctx)
	require.NoError(t, err)
	released := false
	release := func() {
		if released {
			return
		}
		released = true
		if _, err := other.Exec(context.Background(), "SELECT pg_catalog.set_config('application_name', '', false)"); err != nil {
			t.Errorf("failed to clear the application_name: %v", err)
		}
		other.Release()
	}
	t.Cleanup(release)
	_, err = other.Exec(ctx, "SELECT pg_catalog.set_config('application_name', 'ace bmap update u 0123456789ab', false)")
	require.NoError(t, err)
	err = newTestBlockmapTask([]string{serviceN1, serviceN2}).Teardown()
	release()
	require.ErrorIs(t, err, utils.ErrTableBusy)
	for _, pool := range pools {
		schema, publication, slot, _ := blockmapObjects(t, pool)
		require.True(t, schema && publication && slot, "a refused teardown must not change a node")
	}

	require.NoError(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Teardown())
	for _, pool := range pools {
		schema, publication, slot, _ := blockmapObjects(t, pool)
		require.False(t, schema || publication || slot,
			"after teardown: schema=%v publication=%v slot=%v", schema, publication, slot)
	}

	// Teardown of a node without blockmap does nothing.
	require.NoError(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Teardown())

	// An init that runs on a node without blockmap stops teardown.
	end := showOtherClaim(t, "ace bmap init x 0123456789ab")
	require.ErrorIs(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Teardown(), utils.ErrTableBusy)
	end()
}

func TestBlockmapInitRefusesForeignSchema(t *testing.T) {
	ctx := context.Background()
	sch := config.Get().BlockMap.SchemaName()
	_, err := pgCluster.Node2Pool.Exec(ctx, "CREATE SCHEMA "+sch)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pgCluster.Node2Pool.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+sch)
	})

	err = newTestBlockmapTask([]string{serviceN1, serviceN2}).Init()
	require.ErrorIs(t, err, blockmap.ErrForeignSchema)
	schema, publication, slot, _ := blockmapObjects(t, pgCluster.Node1Pool)
	require.False(t, schema || publication || slot, "init changed node 1 although node 2 has a foreign schema")
}

// TestBlockmapKeepsForeignObjects checks that init refuses a publication
// and a slot with the names of blockmap that it did not create, and that
// teardown of a node without blockmap keeps them.
func TestBlockmapKeepsForeignObjects(t *testing.T) {
	ctx := context.Background()
	cfg := config.Get().BlockMap
	pub := pgx.Identifier{cfg.Publication()}.Sanitize()
	_, err := pgCluster.Node2Pool.Exec(ctx, "CREATE PUBLICATION "+pub)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pgCluster.Node2Pool.Exec(context.Background(), "DROP PUBLICATION IF EXISTS "+pub)
	})

	err = newTestBlockmapTask([]string{serviceN1, serviceN2}).Init()
	require.ErrorIs(t, err, blockmap.ErrNameInUse)
	schema, publication, slot, _ := blockmapObjects(t, pgCluster.Node1Pool)
	require.False(t, schema || publication || slot, "init changed node 1 although node 2 has a foreign publication")

	_, err = pgCluster.Node2Pool.Exec(ctx, "DROP PUBLICATION "+pub)
	require.NoError(t, err)
	_, err = pgCluster.Node2Pool.Exec(ctx,
		"SELECT pg_catalog.pg_create_logical_replication_slot($1, 'pgoutput')", cfg.Slot())
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pgCluster.Node2Pool.Exec(context.Background(),
			"SELECT pg_catalog.pg_drop_replication_slot(slot_name) FROM pg_catalog.pg_replication_slots WHERE slot_name = $1",
			cfg.Slot())
	})

	err = newTestBlockmapTask([]string{serviceN1, serviceN2}).Init()
	require.ErrorIs(t, err, blockmap.ErrNameInUse)

	_, err = pgCluster.Node2Pool.Exec(ctx, "CREATE PUBLICATION "+pub)
	require.NoError(t, err)
	task := newTestBlockmapTask([]string{serviceN1, serviceN2})
	task.Force = true
	require.NoError(t, task.Teardown())
	schema, publication, slot, _ = blockmapObjects(t, pgCluster.Node2Pool)
	require.False(t, schema, "teardown created a schema")
	require.True(t, publication && slot, "teardown dropped objects that blockmap did not create: publication=%v slot=%v",
		publication, slot)
}

// cleanupBlockmap registers the teardown of blockmap and the drop of table
// q on both nodes. It is registered before the table and blockmap are
// made, so it runs also when making them fails half way.
func cleanupBlockmap(t *testing.T, q string) {
	t.Helper()
	t.Cleanup(func() {
		cleanup := newTestBlockmapTask([]string{serviceN1, serviceN2})
		cleanup.Force = true
		if err := cleanup.Teardown(); err != nil {
			t.Errorf("blockmap teardown in cleanup failed: %v", err)
		}
		for _, pool := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
			_, _ = pool.Exec(context.Background(), "DROP TABLE IF EXISTS "+q)
		}
	})
}

// setupBlockmapTable creates schema.table with the rows of the customers
// table on both nodes, outside replication, and initialises blockmap.
func setupBlockmapTable(t *testing.T, table string, composite bool) string {
	t.Helper()
	ctx := context.Background()
	q := testSchema + "." + table
	cleanupBlockmap(t, q)
	for _, pool := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
		require.NoError(t, createTestTable(ctx, pool, testSchema, table))
		_, err := pool.Exec(ctx, "TRUNCATE "+q)
		require.NoError(t, err)
		_, err = pool.Exec(ctx, "INSERT INTO "+q+" SELECT * FROM "+testSchema+".customers")
		require.NoError(t, err)
		if composite {
			_, err = pool.Exec(ctx, "ALTER TABLE "+q+" DROP CONSTRAINT "+table+"_pkey, ADD PRIMARY KEY (index, customer_id)")
			require.NoError(t, err)
		}
	}
	require.NoError(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Init())
	return q
}

// newTestBlockmapTableTask returns a blockmap task on table q.
func newTestBlockmapTableTask(q string) *blockmap.Task {
	task := newTestBlockmapTask([]string{serviceN1, serviceN2})
	task.QualifiedTableName = q
	task.BlockSize = 1000
	return task
}

// blockTableOf returns the quoted block table of q from the metadata of
// node 1.
func blockTableOf(t *testing.T, q string) string {
	t.Helper()
	bt, err := readBlockTable(q)
	require.NoError(t, err)
	return bt
}

// readBlockTable returns the quoted block table of q from the metadata of
// node 1.
func readBlockTable(q string) (string, error) {
	schema, table, _ := strings.Cut(q, ".")
	sch := config.Get().BlockMap.SchemaName()
	var name string
	err := pgCluster.Node1Pool.QueryRow(context.Background(),
		"SELECT block_table FROM "+sch+".ace_blockmap_metadata WHERE schema_name = $1 AND table_name = $2",
		schema, table).Scan(&name)
	return pgx.Identifier{sch, name}.Sanitize(), err
}

// nodeBlockHashes returns the hash of each block in the block table bt of a
// node, by the start of the block.
func nodeBlockHashes(t *testing.T, pool *pgxpool.Pool, bt string) map[string]string {
	t.Helper()
	m, err := readNodeBlockHashes(pool, bt)
	require.NoError(t, err)
	return m
}

// readNodeBlockHashes returns the hash of each block in the block table bt
// of a node, by the start of the block.
func readNodeBlockHashes(pool *pgxpool.Pool, bt string) (map[string]string, error) {
	rows, err := pool.Query(context.Background(), "SELECT (to_jsonb(b) - 'hash' - 'dirty')::text, encode(hash, 'hex') FROM "+bt+" b")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	m := map[string]string{}
	for rows.Next() {
		var id string
		var h string
		if err := rows.Scan(&id, &h); err != nil {
			return nil, err
		}
		m[id] = h
	}
	return m, rows.Err()
}

// blockDiffers returns the starts of the blocks of q whose hash differs
// between the nodes, and the number of dirty blocks on each node.
func blockDiffers(t *testing.T, q string) (differ []string, dirty []int64) {
	t.Helper()
	differ, dirty, err := readBlockDiffers(q)
	require.NoError(t, err)
	return differ, dirty
}

// readBlockDiffers returns the starts of the blocks of q whose hash
// differs between the nodes, and the number of dirty blocks on each node.
// It returns an error instead of failing the test, so that a poll can try
// again.
func readBlockDiffers(q string) (differ []string, dirty []int64, err error) {
	ctx := context.Background()
	bt, err := readBlockTable(q)
	if err != nil {
		return nil, nil, err
	}
	var lists []map[string]string
	for _, pool := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
		list, err := readNodeBlockHashes(pool, bt)
		if err != nil {
			return nil, nil, err
		}
		lists = append(lists, list)
		var n int64
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM "+bt+" WHERE dirty").Scan(&n); err != nil {
			return nil, nil, err
		}
		dirty = append(dirty, n)
	}
	if len(lists[0]) != len(lists[1]) {
		return nil, nil, fmt.Errorf("node 1 has %d blocks and node 2 has %d", len(lists[0]), len(lists[1]))
	}
	for id, h := range lists[0] {
		if lists[1][id] != h {
			differ = append(differ, id)
		}
	}
	return differ, dirty, nil
}

func TestBlockmapBuildUpdateTeardownTable(t *testing.T) {
	ctx := context.Background()
	q := setupBlockmapTable(t, "bm_customers_upd", false)
	require.NoError(t, newTestBlockmapTableTask(q).Build())
	differ, dirty := blockDiffers(t, q)
	require.Empty(t, differ, "equal tables must have equal blocks")
	require.Equal(t, []int64{0, 0}, dirty)

	_, err := pgCluster.Node2Pool.Exec(ctx, "UPDATE "+q+" SET city = 'changed' WHERE index = 1234")
	require.NoError(t, err)
	require.NoError(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Update())
	differ, dirty = blockDiffers(t, q)
	require.Len(t, differ, 1, "one changed row must change one block")
	require.Equal(t, []int64{0, 0}, dirty, "update must leave no dirty block")

	require.NoError(t, newTestBlockmapTableTask(q).TeardownTable())
	for _, pool := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
		var inPub bool
		require.NoError(t, pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_publication_tables WHERE pubname = $1 AND tablename = $2)",
			config.Get().BlockMap.Publication(), "bm_customers_upd").Scan(&inPub))
		require.False(t, inPub, "teardown-table must take the table out of the publication")
	}
}

// TestBlockmapKeyCollation builds a block list of a table whose text key has
// a collation other than the default of the database, and checks that CDC
// finds the block of a changed key.
func TestBlockmapKeyCollation(t *testing.T) {
	ctx := context.Background()
	var dbColl string
	require.NoError(t, pgCluster.Node1Pool.QueryRow(ctx,
		"SELECT datcollate FROM pg_database WHERE datname = current_database()").Scan(&dbColl))
	coll := "C"
	if dbColl == "C" {
		coll = "POSIX"
	}
	q := testSchema + ".bm_coll"
	cleanupBlockmap(t, q)
	for _, pool := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
		_, err := pool.Exec(ctx, "DROP TABLE IF EXISTS "+q)
		require.NoError(t, err)
		_, err = pool.Exec(ctx, "CREATE TABLE "+q+" (id text COLLATE \""+coll+"\" PRIMARY KEY, v int)")
		require.NoError(t, err)
		// Lower and upper case keys sort apart in "C" and "POSIX", and
		// together in most other collations.
		_, err = pool.Exec(ctx, "INSERT INTO "+q+" SELECT p || g, g FROM generate_series(1, 2500) g, unnest(ARRAY['k', 'K']) p")
		require.NoError(t, err)
	}
	require.NoError(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Init())
	require.NoError(t, newTestBlockmapTableTask(q).Build())

	_, err := pgCluster.Node2Pool.Exec(ctx, "UPDATE "+q+" SET v = -1 WHERE id = 'K1234'")
	require.NoError(t, err)
	require.NoError(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Update())
	differ, dirty := blockDiffers(t, q)
	require.Len(t, differ, 1)
	require.Equal(t, []int64{0, 0}, dirty)
}

// TestBlockmapRefusesOtherHashVersion checks that a block list hashed with
// another hash version is not used.
func TestBlockmapRefusesOtherHashVersion(t *testing.T) {
	ctx := context.Background()
	q := setupBlockmapTable(t, "bm_customers_ver", false)
	require.NoError(t, newTestBlockmapTableTask(q).Build())
	_, err := pgCluster.Node1Pool.Exec(ctx, "UPDATE "+config.Get().BlockMap.SchemaName()+
		".ace_blockmap_metadata SET hash_version = hash_version - 1")
	require.NoError(t, err)
	require.ErrorIs(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Update(), blockmap.ErrStaleBlockList)
}

// TestBlockmapUpdateMovesKey changes the key of a row on one node so that
// the row moves from one block to another. Both blocks must differ.
func TestBlockmapUpdateMovesKey(t *testing.T) {
	ctx := context.Background()
	q := setupBlockmapTable(t, "bm_customers_move", false)
	require.NoError(t, newTestBlockmapTableTask(q).Build())

	_, err := pgCluster.Node2Pool.Exec(ctx, "UPDATE "+q+" SET index = index + 1000000 WHERE index = 1234")
	require.NoError(t, err)
	require.NoError(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Update())
	differ, dirty := blockDiffers(t, q)
	require.Len(t, differ, 2, "the block of the old key and the block of the new key must differ")
	require.Equal(t, []int64{0, 0}, dirty)
}

// TestBlockmapFreesSlots checks that build and update leave the slot of
// blockmap free on both nodes when they return, and that no temporary slot
// of build is left.
func TestBlockmapFreesSlots(t *testing.T) {
	ctx := context.Background()
	q := setupBlockmapTable(t, "bm_customers_free", false)
	requireFree := func(command string) {
		t.Helper()
		for _, pool := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
			var busy int
			require.NoError(t, pool.QueryRow(ctx,
				"SELECT count(*) FROM pg_replication_slots WHERE (slot_name = $1 AND active) OR slot_name LIKE 'ace_blockmap_build_%'",
				config.Get().BlockMap.Slot()).Scan(&busy))
			require.Zero(t, busy, "%s must leave the slot of blockmap free and no temporary slot", command)
		}
	}
	require.NoError(t, newTestBlockmapTableTask(q).Build())
	requireFree("build")

	_, err := pgCluster.Node2Pool.Exec(ctx, "UPDATE "+q+" SET city = 'changed' WHERE index = 1234")
	require.NoError(t, err)
	require.NoError(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Update())
	requireFree("update")
}

// TestBlockmapRefusesReplicaIdentityFull checks that build refuses a table
// whose replica identity does not give the key of a change.
func TestBlockmapRefusesReplicaIdentityFull(t *testing.T) {
	ctx := context.Background()
	q := setupBlockmapTable(t, "bm_customers_full", false)
	_, err := pgCluster.Node1Pool.Exec(ctx, "ALTER TABLE "+q+" REPLICA IDENTITY FULL")
	require.NoError(t, err)
	err = newTestBlockmapTableTask(q).Build()
	require.Error(t, err)
	require.Contains(t, err.Error(), "REPLICA IDENTITY DEFAULT")
}

// TestBlockmapRefusesChangedColumns checks that a block list built before a
// new column was added is refused: the new column changes the rows without
// a change in the slot.
func TestBlockmapRefusesChangedColumns(t *testing.T) {
	ctx := context.Background()
	q := setupBlockmapTable(t, "bm_customers_cols", false)
	require.NoError(t, newTestBlockmapTableTask(q).Build())
	for i, pool := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
		_, err := pool.Exec(ctx, fmt.Sprintf("ALTER TABLE %s ADD COLUMN extra int DEFAULT %d", q, i))
		require.NoError(t, err)
	}
	err := newTestBlockmapTask([]string{serviceN1, serviceN2}).Update()
	require.ErrorIs(t, err, blockmap.ErrStaleBlockList)
}

// dropBlockListOnNode removes the block list of q from one node only, as a
// teardown-table that stopped after the other nodes does.
func dropBlockListOnNode(t *testing.T, pool *pgxpool.Pool, q string) {
	t.Helper()
	ctx := context.Background()
	cfg := config.Get().BlockMap
	bt := blockTableOf(t, q)
	schema, table, _ := strings.Cut(q, ".")
	_, err := pool.Exec(ctx, "ALTER PUBLICATION "+pgx.Identifier{cfg.Publication()}.Sanitize()+" DROP TABLE "+q)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, "DROP TABLE "+bt)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, "DELETE FROM "+cfg.SchemaName()+".ace_blockmap_metadata WHERE schema_name = $1 AND table_name = $2",
		schema, table)
	require.NoError(t, err)
}

// TestBlockmapListsPerNode builds block lists of two tables and removes the
// block list of one of them, u, on node 2 only. Each node must keep its own
// block lists fresh: update and listen must mark the changes of u on node
// 1. table-diff of the other table must use its block lists, and table-diff
// of u must stop with an error, not compare the whole table, also when a
// block list on node 1 is stale.
func TestBlockmapListsPerNode(t *testing.T) {
	ctx := context.Background()
	q := setupBlockmapTable(t, "bm_lists_t", false)
	u := testSchema + ".bm_lists_u"
	t.Cleanup(func() {
		for _, pool := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
			_, _ = pool.Exec(context.Background(), "DROP TABLE IF EXISTS "+u)
		}
	})
	for _, pool := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
		require.NoError(t, createTestTable(ctx, pool, testSchema, "bm_lists_u"))
		_, err := pool.Exec(ctx, "TRUNCATE "+u)
		require.NoError(t, err)
		_, err = pool.Exec(ctx, "INSERT INTO "+u+" SELECT * FROM "+testSchema+".customers")
		require.NoError(t, err)
	}
	require.NoError(t, newTestBlockmapTableTask(q).Build())
	require.NoError(t, newTestBlockmapTableTask(u).Build())
	bt := blockTableOf(t, u)
	dropBlockListOnNode(t, pgCluster.Node2Pool, u)

	before := nodeBlockHashes(t, pgCluster.Node1Pool, bt)
	changedBlocks := func() int {
		changed := 0
		for id, h := range nodeBlockHashes(t, pgCluster.Node1Pool, bt) {
			if h != before[id] {
				changed++
			}
		}
		return changed
	}
	_, err := pgCluster.Node1Pool.Exec(ctx, "UPDATE "+u+" SET city = 'changed' WHERE index = 1234")
	require.NoError(t, err)
	_, err = pgCluster.Node2Pool.Exec(ctx, "UPDATE "+q+" SET city = 'changed' WHERE index = 1234")
	require.NoError(t, err)
	require.NoError(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Update())
	require.Equal(t, 1, changedBlocks(), "update must hash again the changed block of u on node 1")

	stop, running := runListen(t)
	_, err = pgCluster.Node1Pool.Exec(ctx, "UPDATE "+u+" SET city = 'changed' WHERE index = 4321")
	require.NoError(t, err)
	require.Eventually(t, func() bool { return changedBlocks() == 2 }, 30*time.Second, 100*time.Millisecond,
		"listen did not hash again the changed block of u on node 1")
	require.True(t, running(), "a block list on one node only must not stop listen")
	require.NoError(t, stop())

	filter, err := newTestBlockmapTableTask(q).Narrow()
	require.NoError(t, err)
	require.NotEqual(t, "FALSE", filter, "the changed block of the other table must differ")
	_, err = newTestBlockmapTableTask(u).Narrow()
	require.ErrorIs(t, err, blockmap.ErrNotOnAllNodes)
	require.ErrorContains(t, err, "node(s) "+serviceN2+" have none")

	// A stale block list of the other table, and then of u itself, must
	// not change the error.
	for _, stale := range []string{q, u} {
		_, err = pgCluster.Node1Pool.Exec(ctx, "VACUUM FULL "+stale)
		require.NoError(t, err)
		_, err = newTestBlockmapTableTask(u).Narrow()
		require.ErrorIs(t, err, blockmap.ErrNotOnAllNodes, "with a stale block list of %s", stale)
	}
}

// TestBlockmapRefusesOtherGeneration gives the block list of a table on one
// node another generation, as a build that stopped after the other nodes
// leaves it. table-diff must stop with an error that names the generation
// of each node, and a new build must make the lists usable again.
func TestBlockmapRefusesOtherGeneration(t *testing.T) {
	ctx := context.Background()
	q := setupBlockmapTable(t, "bm_customers_gen", false)
	require.NoError(t, newTestBlockmapTableTask(q).Build())
	schema, table, _ := strings.Cut(q, ".")
	_, err := pgCluster.Node2Pool.Exec(ctx, "UPDATE "+config.Get().BlockMap.SchemaName()+
		".ace_blockmap_metadata SET generation = generation - interval '1 microsecond' WHERE schema_name = $1 AND table_name = $2",
		schema, table)
	require.NoError(t, err)

	_, err = newTestBlockmapTableTask(q).Narrow()
	require.ErrorIs(t, err, blockmap.ErrNotOnAllNodes)
	require.Contains(t, err.Error(), serviceN1+": ")
	require.Contains(t, err.Error(), serviceN2+": ")
	require.Contains(t, err.Error(), "run blockmap build "+q+" again")
	// A limit of connections too low for the block lists gives the same
	// error.
	one := newTestBlockmapTableTask(q)
	one.MaxConnections = 1
	_, err = one.Narrow()
	require.ErrorIs(t, err, blockmap.ErrNotOnAllNodes)

	require.NoError(t, newTestBlockmapTableTask(q).Build())
	filter, err := newTestBlockmapTableTask(q).Narrow()
	require.NoError(t, err)
	require.Equal(t, "FALSE", filter)
}

// TestBlockmapStructureNeedsAllNodes checks that the commands that change
// the structure refuse a task that does not select every node, and change
// nothing then.
func TestBlockmapStructureNeedsAllNodes(t *testing.T) {
	q := setupBlockmapTable(t, "bm_customers_all", false)
	one := newTestBlockmapTask([]string{serviceN1})
	one.QualifiedTableName = q
	require.ErrorContains(t, one.Build(), "must change every node")
	require.ErrorContains(t, one.TeardownTable(), "must change every node")
	require.ErrorContains(t, one.Teardown(), "must change every node")
	require.ErrorContains(t, one.Init(), "must change every node")
	for _, pool := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
		schema, publication, slot, _ := blockmapObjects(t, pool)
		require.True(t, schema && publication && slot, "a refused command must not change a node")
	}
	_, err := readBlockTable(q)
	require.ErrorIs(t, err, pgx.ErrNoRows, "a refused build must not store a block list")
}

// TestBlockmapInitCompletesNodes removes blockmap from one node, as an init
// that stopped after the other node leaves it. The node counts as a node
// without block lists: table-diff must stop with an error for a table with
// a block list on the other node, and compare the whole table for a table
// with no block list. init must add blockmap to that node only.
func TestBlockmapInitCompletesNodes(t *testing.T) {
	ctx := context.Background()
	q := setupBlockmapTable(t, "bm_customers_init", false)
	u := testSchema + ".bm_customers_init_nolist"
	for _, pool := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
		require.NoError(t, createTestTable(ctx, pool, testSchema, "bm_customers_init_nolist"))
		t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "DROP TABLE IF EXISTS "+u) })
	}
	require.NoError(t, newTestBlockmapTableTask(q).Build())
	cfg := config.Get().BlockMap
	_, err := pgCluster.Node2Pool.Exec(ctx,
		"SELECT pg_catalog.pg_drop_replication_slot($1)", cfg.Slot())
	require.NoError(t, err)
	_, err = pgCluster.Node2Pool.Exec(ctx, "DROP PUBLICATION "+pgx.Identifier{cfg.Publication()}.Sanitize())
	require.NoError(t, err)
	_, err = pgCluster.Node2Pool.Exec(ctx, "DROP SCHEMA "+cfg.SchemaName()+" CASCADE")
	require.NoError(t, err)
	var slotBefore string
	require.NoError(t, pgCluster.Node1Pool.QueryRow(ctx,
		"SELECT restart_lsn::text FROM pg_replication_slots WHERE slot_name = $1", cfg.Slot()).Scan(&slotBefore))

	_, err = newTestBlockmapTableTask(q).Narrow()
	require.ErrorIs(t, err, blockmap.ErrNotOnAllNodes)
	_, err = newTestBlockmapTableTask(u).Narrow()
	require.ErrorIs(t, err, blockmap.ErrNoBlockList)
	require.NotErrorIs(t, err, blockmap.ErrNotOnAllNodes)
	require.ErrorContains(t, newTestBlockmapTableTask(q).Build(), "has no blockmap")

	require.NoError(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Init())
	schema, publication, slot, metadata := blockmapObjects(t, pgCluster.Node2Pool)
	require.True(t, schema && publication && slot && metadata, "init must complete node 2")
	var slotAfter string
	require.NoError(t, pgCluster.Node1Pool.QueryRow(ctx,
		"SELECT restart_lsn::text FROM pg_replication_slots WHERE slot_name = $1", cfg.Slot()).Scan(&slotAfter))
	require.Equal(t, slotBefore, slotAfter, "init must not change node 1")

	// A node with blockmap but without its slot is refused.
	_, err = pgCluster.Node2Pool.Exec(ctx,
		"SELECT pg_catalog.pg_drop_replication_slot($1)", cfg.Slot())
	require.NoError(t, err)
	require.ErrorContains(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Init(), "replication slot")
}

// execWithoutDDLReplication runs stmts on pool in one transaction in which
// Spock does not replicate DDL.
func execWithoutDDLReplication(t *testing.T, pool *pgxpool.Pool, stmts ...string) {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx, `SELECT set_config('spock.enable_ddl_replication', 'off', true),
		set_config('spock.include_ddl_repset', 'off', true)`)
	require.NoError(t, err)
	for _, s := range stmts {
		_, err = tx.Exec(ctx, s) // nosemgrep
		require.NoError(t, err)
	}
	require.NoError(t, tx.Commit(ctx))
}

// TestBlockmapTeardownFailsAfterSlotDrop makes the drop of the publication
// fail on node 2, after teardown dropped the slot there. The error must
// name both nodes as changed, and a second teardown must remove blockmap
// from both nodes.
func TestBlockmapTeardownFailsAfterSlotDrop(t *testing.T) {
	setupBlockmapTable(t, "bm_customers_teardown", false)
	fn := testSchema + ".bm_refuse_drop_publication"
	execWithoutDDLReplication(t, pgCluster.Node2Pool,
		"CREATE FUNCTION "+fn+"() RETURNS event_trigger LANGUAGE plpgsql AS "+
			"$$BEGIN RAISE EXCEPTION 'the test refuses DROP PUBLICATION'; END$$",
		"CREATE EVENT TRIGGER bm_refuse_drop_publication ON ddl_command_start "+
			"WHEN TAG IN ('DROP PUBLICATION') EXECUTE FUNCTION "+fn+"()")
	allowDrop := func() {
		execWithoutDDLReplication(t, pgCluster.Node2Pool,
			"DROP EVENT TRIGGER IF EXISTS bm_refuse_drop_publication", "DROP FUNCTION IF EXISTS "+fn+"()")
	}
	t.Cleanup(allowDrop)

	err := newTestBlockmapTask([]string{serviceN1, serviceN2}).Teardown()
	require.ErrorContains(t, err, "it changed node(s) "+serviceN1+", "+serviceN2)
	schema, publication, slot, _ := blockmapObjects(t, pgCluster.Node2Pool)
	require.True(t, schema && publication && !slot,
		"node 2 after the failed teardown: schema=%v publication=%v slot=%v", schema, publication, slot)

	allowDrop()
	require.NoError(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Teardown())
	for _, pool := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
		schema, publication, slot, _ := blockmapObjects(t, pool)
		require.False(t, schema || publication || slot,
			"after the second teardown: schema=%v publication=%v slot=%v", schema, publication, slot)
	}
}

// TestBlockmapUnreachableNode adds to the cluster a node that cannot be
// reached. The commands that change the structure must refuse to run,
// name the node and change nothing.
func TestBlockmapUnreachableNode(t *testing.T) {
	q := setupBlockmapTable(t, "bm_customers_down", false)
	cluster := writeClusterWithDeadNode(t)
	task := newTestBlockmapTask(nil)
	task.ClusterName = cluster
	task.QualifiedTableName = q
	task.BlockSize = 1000
	err := task.Build()
	require.ErrorContains(t, err, "cannot connect to node(s) n-dead")
	require.ErrorContains(t, err, "no node was changed")
	_, err = readBlockTable(q)
	require.ErrorIs(t, err, pgx.ErrNoRows, "a refused build must not store a block list")
}

// writeClusterWithDeadNode writes a cluster file with the nodes of the test
// cluster and a node "n-dead" on a port where no server listens, and
// returns the name of the cluster.
func writeClusterWithDeadNode(t *testing.T) string {
	t.Helper()
	data, err := os.ReadFile(pgCluster.ClusterName + ".json")
	require.NoError(t, err)
	var cfg types.ClusterConfig
	require.NoError(t, json.Unmarshal(data, &cfg))
	name := pgCluster.ClusterName + "_dead"
	cfg.ClusterName = name
	dead := cfg.NodeGroups[0]
	dead.Name = "n-dead"
	dead.PublicIP = "127.0.0.1"
	dead.Port = "1"
	cfg.NodeGroups = append(cfg.NodeGroups, dead)
	out, err := json.MarshalIndent(cfg, "", "  ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(name+".json", out, 0o644))
	t.Cleanup(func() { _ = os.Remove(name + ".json") })
	return name
}

// TestBlockmapUnchangedToastKey updates a row whose key is stored out of
// line and does not change. The change has no text of the key; the block
// of the row must still be found.
func TestBlockmapUnchangedToastKey(t *testing.T) {
	ctx := context.Background()
	q := testSchema + ".bm_toast"
	cleanupBlockmap(t, q)
	for _, pool := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
		_, err := pool.Exec(ctx, "CREATE TABLE "+q+" (id text PRIMARY KEY, v int)")
		require.NoError(t, err)
		_, err = pool.Exec(ctx, "ALTER TABLE "+q+" ALTER COLUMN id SET STORAGE EXTERNAL")
		require.NoError(t, err)
		// A key of 2100 bytes is stored out of line in the table, and
		// still fits in an index row.
		_, err = pool.Exec(ctx, "INSERT INTO "+q+" SELECT lpad(g::text, 4, '0') || repeat('x', 2096), g FROM generate_series(1, 100) g")
		require.NoError(t, err)
	}
	require.NoError(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Init())
	task := newTestBlockmapTableTask(q)
	task.BlockSize = 10
	require.NoError(t, task.Build())

	_, err := pgCluster.Node2Pool.Exec(ctx, "UPDATE "+q+" SET v = -1 WHERE id LIKE '0042%'")
	require.NoError(t, err)
	require.NoError(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Update())
	differ, dirty := blockDiffers(t, q)
	require.Len(t, differ, 1)
	require.Equal(t, []int64{0, 0}, dirty)
}

// waitForBuildSlot waits until build has created its temporary slot on
// node 2 and waits there for the transactions that run.
func waitForBuildSlot(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool {
		var waiting bool
		_ = pgCluster.Node2Pool.QueryRow(context.Background(),
			"SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name LIKE 'ace_blockmap_build_%' AND temporary)").Scan(&waiting)
		return waiting
	}, 20*time.Second, 10*time.Millisecond, "build did not create its temporary slot on node 2")
}

// waitForBuildSnapshot waits until the temporary slot of build on node 2
// has its consistent point: a transaction that commits after this is not in
// the snapshot of build.
func waitForBuildSnapshot(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool {
		var ready bool
		_ = pgCluster.Node2Pool.QueryRow(context.Background(),
			"SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name LIKE 'ace_blockmap_build_%' "+
				"AND temporary AND confirmed_flush_lsn IS NOT NULL)").Scan(&ready)
		return ready
	}, 20*time.Second, 10*time.Millisecond, "build did not take its snapshot on node 2")
}

// startBuild runs build of task in a goroutine with a context of the test.
// The returned function cancels build and waits for it, unless its result
// was already received; it must run before the cleanup of the table.
func startBuild(task *blockmap.Task) (<-chan error, *bool, func()) {
	ctx, cancel := context.WithCancel(context.Background())
	task.Ctx = ctx
	built := make(chan error, 1)
	go func() { built <- task.Build() }()
	joined := false
	return built, &joined, func() {
		cancel()
		if !joined {
			<-built
		}
	}
}

// requireBuildWaits checks that build has not ended 500 ms after it began
// to wait on node 2.
func requireBuildWaits(t *testing.T, built <-chan error, joined *bool) {
	t.Helper()
	waitForBuildSlot(t)
	requireRuns(t, built, joined)
}

// requireRuns checks that build has not ended in 500 ms.
func requireRuns(t *testing.T, built <-chan error, joined *bool) {
	t.Helper()
	select {
	case err := <-built:
		*joined = true
		t.Fatalf("build ended while it had to wait: %v", err)
	case <-time.After(500 * time.Millisecond):
	}
}

// startListen runs blockmap listen in a goroutine and waits until it holds
// the slot of node 2. A rehash interval of zero keeps the default. The
// returned function stops listen and waits for it; it can run more than
// once.
func startListen(t *testing.T, rehashInterval time.Duration) func() {
	t.Helper()
	return startListenOn(t, []string{serviceN1, serviceN2}, rehashInterval)
}

// startListenOn starts blockmap listen on the nodes and waits until it holds
// the slot of node 2. The returned function stops it.
func startListenOn(t *testing.T, nodes []string, rehashInterval time.Duration) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	task := newTestBlockmapTask(nodes)
	task.Ctx = ctx
	if rehashInterval > 0 {
		task.RehashInterval = rehashInterval
	}
	done := make(chan error, 1)
	go func() { done <- task.Listen(ctx) }()
	var once sync.Once
	stop := func() { once.Do(func() { cancel(); <-done }) }
	t.Cleanup(stop)
	require.Eventually(t, func() bool { return slotPID(t) != nil }, 20*time.Second, 50*time.Millisecond,
		"blockmap listen did not start")
	return stop
}

// slotPID returns the process that uses the slot of blockmap on node 2, or
// nil.
func slotPID(t *testing.T) *int32 {
	var pid *int32
	_ = pgCluster.Node2Pool.QueryRow(context.Background(),
		"SELECT active_pid FROM pg_replication_slots WHERE slot_name = $1 AND active", config.Get().BlockMap.Slot()).Scan(&pid)
	return pid
}

// metadataRows returns the number of metadata rows of q on node 2.
func metadataRows(t *testing.T, q string) int {
	t.Helper()
	return metadataRowsOn(t, pgCluster.Node2Pool, q)
}

// metadataRowsOn returns the number of metadata rows of q on the node of
// pool.
func metadataRowsOn(t *testing.T, pool *pgxpool.Pool, q string) int {
	t.Helper()
	schema, table, _ := strings.Cut(q, ".")
	metadata := config.Get().BlockMap.SchemaName() + ".ace_blockmap_metadata"
	var rows int
	require.NoError(t, pool.QueryRow(context.Background(),
		"SELECT count(*) FROM "+metadata+" WHERE schema_name = $1 AND table_name = $2",
		schema, table).Scan(&rows))
	return rows
}

// waitForClaim waits until a session of the blockmap command on the node of
// pool shows the claim, and returns the tag of that command. An empty tag
// matches any tag.
func waitForClaim(t *testing.T, pool *pgxpool.Pool, command, claim, tag string) string {
	t.Helper()
	pattern := "ace bmap " + command + " " + claim + " %"
	if tag != "" {
		pattern = "ace bmap " + command + " " + claim + " " + tag
	}
	var found string
	require.Eventually(t, func() bool {
		return pool.QueryRow(context.Background(),
			"SELECT split_part(application_name, ' ', 5) FROM pg_stat_activity WHERE application_name LIKE $1 LIMIT 1",
			pattern).Scan(&found) == nil
	}, time.Minute, 50*time.Millisecond, "no session of %s shows the claim %s", command, claim)
	return found
}

// waitForStreamWait waits until the blockmap command shows the claim on
// node 1 and the same claim without s on node 2. The command takes s on the
// nodes in the order of their names, so it has taken s on node 1 and waits
// for s on node 2.
func waitForStreamWait(t *testing.T, command, claim string) {
	t.Helper()
	tag := waitForClaim(t, pgCluster.Node1Pool, command, claim, "")
	rest := strings.ReplaceAll(claim, "s", "")
	if rest == "" {
		rest = "-"
	}
	waitForClaim(t, pgCluster.Node2Pool, command, rest, tag)
}

// TestBlockmapBuildWaitsForWriters changes a row on node 2 in a transaction
// that is open while the table joins the publication, and commits it while
// build waits. The slot gives no change for it, so the hash of build must
// have the row as committed.
func TestBlockmapBuildWaitsForWriters(t *testing.T) {
	ctx := context.Background()
	q := setupBlockmapTable(t, "bm_open_writer", false)
	tx, err := pgCluster.Node2Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(context.Background()) }()
	_, err = tx.Exec(ctx, "UPDATE "+q+" SET city = 'changed' WHERE index = 4321")
	require.NoError(t, err)

	built, joined, stop := startBuild(newTestBlockmapTableTask(q))
	defer stop()
	requireBuildWaits(t, built, joined)
	require.NoError(t, tx.Commit(ctx))
	err = <-built
	*joined = true
	require.NoError(t, err)

	differ, _ := blockDiffers(t, q)
	require.Len(t, differ, 1, "the hash of build must have the row changed by the open transaction")
}

// TestBlockmapBuildWaitsForPreparedWriter is the same, but the writer has
// run PREPARE TRANSACTION and is committed from another session. It needs
// max_prepared_transactions above zero on node 2.
func TestBlockmapBuildWaitsForPreparedWriter(t *testing.T) {
	ctx := context.Background()
	var maxPrepared int
	require.NoError(t, pgCluster.Node2Pool.QueryRow(ctx, "SELECT current_setting('max_prepared_transactions')::int").Scan(&maxPrepared))
	if maxPrepared == 0 {
		t.Skip("max_prepared_transactions is 0 on node 2")
	}
	q := setupBlockmapTable(t, "bm_prepared_writer", false)
	defer func() {
		_, _ = pgCluster.Node2Pool.Exec(context.Background(), "ROLLBACK PREPARED 'bm_prepared_writer'")
	}()
	_, err := pgCluster.Node2Pool.Exec(ctx, "BEGIN; UPDATE "+q+" SET city = 'changed' WHERE index = 4321; PREPARE TRANSACTION 'bm_prepared_writer'")
	require.NoError(t, err)

	built, joined, stop := startBuild(newTestBlockmapTableTask(q))
	defer stop()
	requireBuildWaits(t, built, joined)
	_, err = pgCluster.Node2Pool.Exec(ctx, "COMMIT PREPARED 'bm_prepared_writer'")
	require.NoError(t, err)
	err = <-built
	*joined = true
	require.NoError(t, err)

	differ, _ := blockDiffers(t, q)
	require.Len(t, differ, 1, "the hash of build must have the row changed by the prepared transaction")
}

// TestBlockmapBuildWhileListenRuns builds a block list while blockmap
// listen runs. listen does not know the new block list and skips a change
// of the table that comes after the snapshot of build. build must wait
// until listen stops, and then mark the block of that change dirty from its
// own temporary slot, without a hash of all blocks.
func TestBlockmapBuildWhileListenRuns(t *testing.T) {
	ctx := context.Background()
	q := setupBlockmapTable(t, "bm_build_listen", false)
	stopListen := startListen(t, 0)

	task := newTestBlockmapTableTask(q)
	built, joined, stop := startBuild(task)
	defer stop()
	waitForBuildSnapshot(t)
	_, err := pgCluster.Node2Pool.Exec(ctx, "UPDATE "+q+" SET city = 'changed' WHERE index = 4321")
	require.NoError(t, err)
	var walPos string
	require.NoError(t, pgCluster.Node2Pool.QueryRow(ctx, "SELECT pg_current_wal_lsn()::text").Scan(&walPos))
	require.Eventually(t, func() bool {
		var passed bool
		_ = pgCluster.Node2Pool.QueryRow(ctx,
			"SELECT confirmed_flush_lsn >= $2::pg_lsn FROM pg_replication_slots WHERE slot_name = $1",
			config.Get().BlockMap.Slot(), walPos).Scan(&passed)
		return passed
	}, 30*time.Second, 100*time.Millisecond, "listen did not read past the change")
	requireRuns(t, built, joined)
	rows := metadataRows(t, q)
	require.Zero(t, rows, "build must not store the block list while listen holds the slot")

	stopListen()
	err = <-built
	*joined = true
	require.NoError(t, err)
	require.Equal(t, 1, metadataRows(t, q))
	differ, dirty := blockDiffers(t, q)
	require.Empty(t, differ, "the snapshot of build does not see the change")
	require.Equal(t, []int64{0, 1}, dirty, "build must mark only the block of the change dirty")
	require.NoError(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Update())
	differ, dirty = blockDiffers(t, q)
	require.Len(t, differ, 1, "the block of the change must differ after update")
	require.Equal(t, []int64{0, 0}, dirty)
}

// TestBlockmapBuildWaitsForListen runs build while blockmap listen runs on
// node 2 only. build waits for the stream of node 2 and keeps the stream of
// node 1, so it stores nothing on either node while it waits, and it
// leaves listen alone.
func TestBlockmapBuildWaitsForListen(t *testing.T) {
	q := setupBlockmapTable(t, "bm_build_waits", false)
	startListenOn(t, []string{serviceN2}, 0)
	pid := slotPID(t)
	ctx, cancel := context.WithCancel(context.Background())
	task := newTestBlockmapTableTask(q)
	task.Ctx = ctx
	var buildErr error
	done := make(chan struct{})
	go func() { buildErr = task.Build(); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	waitForStreamWait(t, "build", "bs")
	require.Equal(t, pid, slotPID(t), "listen must still read the slot of node 2")
	cancel()
	<-done
	require.ErrorIs(t, buildErr, context.Canceled)
	require.Zero(t, metadataRowsOn(t, pgCluster.Node1Pool, q), "build must store nothing on node 1")
	require.Zero(t, metadataRowsOn(t, pgCluster.Node2Pool, q), "build must store nothing on node 2")
	require.Equal(t, pid, slotPID(t), "build must not stop listen")
}

// TestBlockmapBuildKeepsItsClaim runs a build that replaces a block list
// while listen runs on node 2. While the build waits for the stream of node
// 2, sessions of other commands show b, u and x there, as commands that
// start now and see the build. Only s is in the way of a command that adds
// s, so the build must take the stream after listen ends and store the
// block list.
func TestBlockmapBuildKeepsItsClaim(t *testing.T) {
	q := setupBlockmapTable(t, "bm_build_keeps", false)
	require.NoError(t, newTestBlockmapTableTask(q).Build())
	stop := startListenOn(t, []string{serviceN2}, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	task := newTestBlockmapTableTask(q)
	task.Ctx = ctx
	done := make(chan error, 1)
	go func() { done <- task.Build() }()
	waitForStreamWait(t, "build", "bsu")
	showOtherClaim(t, "ace bmap build b 0123456789ab")
	showOtherClaim(t, "ace bmap update u 0123456789ab")
	showOtherClaim(t, "ace bmap teardown-table x 0123456789ab")
	stop()
	require.NoError(t, <-done, "a command that starts later must not stop build")
	require.Equal(t, 1, metadataRows(t, q))
}

// TestBlockmapListenWaitsForStream starts listen while a session of another
// blockmap command shows s on node 2. listen must wait and must not read the
// slot of node 2 until that command ends.
func TestBlockmapListenWaitsForStream(t *testing.T) {
	q := setupBlockmapTable(t, "bm_listen_waits", false)
	require.NoError(t, newTestBlockmapTableTask(q).Build())
	end := showOtherClaim(t, "ace bmap update us 0123456789ab")
	ctx, cancel := context.WithCancel(context.Background())
	task := newTestBlockmapTask([]string{serviceN1, serviceN2})
	task.Ctx = ctx
	done := make(chan error, 1)
	go func() { done <- task.Listen(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	waitForStreamWait(t, "listen", "s")
	require.Nil(t, slotPID(t), "listen must not read the slot while another command shows s")
	end()
	require.Eventually(t, func() bool { return slotPID(t) != nil }, 30*time.Second, 100*time.Millisecond,
		"listen did not read the slot after the other command ended")
}

// TestBlockmapListenConfirmsIdle writes only to a table without a block
// list while blockmap listen runs. listen must still move the slot past
// the write, so the slot does not keep the WAL.
func TestBlockmapListenConfirmsIdle(t *testing.T) {
	ctx := context.Background()
	q := setupBlockmapTable(t, "bm_listen_idle", false)
	require.NoError(t, newTestBlockmapTableTask(q).Build())
	other := testSchema + ".bm_listen_idle_other"
	_, err := pgCluster.Node2Pool.Exec(ctx, "CREATE TABLE "+other+" (id int PRIMARY KEY)")
	require.NoError(t, err)
	defer func() { _, _ = pgCluster.Node2Pool.Exec(context.Background(), "DROP TABLE IF EXISTS "+other) }()
	startListen(t, 0)

	_, err = pgCluster.Node2Pool.Exec(ctx, "INSERT INTO "+other+" SELECT generate_series(1, 1000)")
	require.NoError(t, err)
	var walPos string
	require.NoError(t, pgCluster.Node2Pool.QueryRow(ctx, "SELECT pg_current_wal_lsn()::text").Scan(&walPos))
	require.Eventually(t, func() bool {
		var passed bool
		_ = pgCluster.Node2Pool.QueryRow(ctx,
			"SELECT confirmed_flush_lsn >= $2::pg_lsn FROM pg_replication_slots WHERE slot_name = $1",
			config.Get().BlockMap.Slot(), walPos).Scan(&passed)
		return passed
	}, 30*time.Second, 100*time.Millisecond, "listen did not confirm the WAL of a table without a block list")
}

// TestBlockmapListenRehashes changes a row on node 2 while blockmap listen
// runs. listen must mark its block and hash it again by itself. Then, with
// a listen that does not hash blocks again, update must hash a block that
// listen marked, while listen holds the slot.
func TestBlockmapListenRehashes(t *testing.T) {
	ctx := context.Background()
	q := setupBlockmapTable(t, "bm_listen_rehash", false)
	require.NoError(t, newTestBlockmapTableTask(q).Build())
	stop := startListen(t, 200*time.Millisecond)

	_, err := pgCluster.Node2Pool.Exec(ctx, "UPDATE "+q+" SET city = 'changed' WHERE index = 4321")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		differ, dirty, err := readBlockDiffers(q)
		return err == nil && len(differ) == 1 && dirty[1] == 0
	}, 30*time.Second, 100*time.Millisecond, "listen did not hash the changed block again")

	stop()
	startListen(t, time.Hour)
	_, err = pgCluster.Node2Pool.Exec(ctx, "UPDATE "+q+" SET city = 'changed again' WHERE index = 77")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_, dirty, err := readBlockDiffers(q)
		return err == nil && dirty[1] == 1
	}, 30*time.Second, 100*time.Millisecond, "listen did not mark the changed block")
	bt := blockTableOf(t, q)
	before := nodeBlockHashes(t, pgCluster.Node2Pool, bt)
	require.NoError(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Update(), "update must work while listen runs")
	_, dirty := blockDiffers(t, q)
	require.Zero(t, dirty[1], "update must hash the dirty block again while listen holds the slot")
	changed := 0
	for id, h := range nodeBlockHashes(t, pgCluster.Node2Pool, bt) {
		if h != before[id] {
			changed++
		}
	}
	require.Equal(t, 1, changed, "update must compute a new hash for the changed block")
}

// TestBlockmapListenFollowsRename changes a row on node 2 in a transaction
// that renames the table before the change and back after it, while
// blockmap listen runs. The stream gives the change under the other name;
// listen must still mark its block.
func TestBlockmapListenFollowsRename(t *testing.T) {
	ctx := context.Background()
	q := setupBlockmapTable(t, "bm_listen_rename", false)
	require.NoError(t, newTestBlockmapTableTask(q).Build())
	startListen(t, 200*time.Millisecond)

	_, err := pgCluster.Node2Pool.Exec(ctx, "BEGIN; ALTER TABLE "+q+" RENAME TO bm_listen_rename_tmp; "+
		"UPDATE "+testSchema+".bm_listen_rename_tmp SET city = 'changed' WHERE index = 4321; "+
		"ALTER TABLE "+testSchema+".bm_listen_rename_tmp RENAME TO bm_listen_rename; COMMIT")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		differ, dirty, err := readBlockDiffers(q)
		return err == nil && len(differ) == 1 && dirty[1] == 0
	}, 30*time.Second, 100*time.Millisecond, "listen did not mark the block of a change under another name")
}

// runListen runs blockmap listen in a goroutine and waits until it holds
// the slot of node 2. The returned function stops listen and returns its
// error; running reports whether listen still runs.
func runListen(t *testing.T) (stop func() error, running func() bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	task := newTestBlockmapTask([]string{serviceN1, serviceN2})
	task.Ctx = ctx
	task.RehashInterval = 200 * time.Millisecond
	// done is closed when listen returns; err is its result then.
	done := make(chan struct{})
	var err error
	go func() {
		err = task.Listen(ctx)
		close(done)
	}()
	stop = func() error {
		cancel()
		<-done
		return err
	}
	t.Cleanup(func() { _ = stop() })
	running = func() bool {
		select {
		case <-done:
			return false
		default:
			return true
		}
	}
	require.Eventually(t, func() bool { return slotPID(t) != nil }, 20*time.Second, 50*time.Millisecond,
		"blockmap listen did not start")
	return stop, running
}

// TestBlockmapRefusesKeyType builds a block list of a table whose key is
// an enum, a domain over an enum, an array or a composite type. Build must
// refuse each of them: blockmap supports only key columns of base types.
func TestBlockmapRefusesKeyType(t *testing.T) {
	for _, keyType := range []string{"enum", "domain", "array", "composite"} {
		t.Run(keyType, func(t *testing.T) { testBlockmapKeyType(t, keyType) })
	}
}

// testBlockmapKeyType creates on both nodes a table whose key column is of
// the kind keyType and checks that build refuses it.
func testBlockmapKeyType(t *testing.T, keyType string) {
	ctx := context.Background()
	q := testSchema + ".bm_type_key"
	typ := testSchema + ".bm_label"
	// The cleanups run in reverse order: the type is dropped after the table.
	t.Cleanup(func() {
		for _, pool := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
			_, _ = pool.Exec(context.Background(), "DROP TYPE IF EXISTS "+typ+" CASCADE")
		}
	})
	cleanupBlockmap(t, q)
	column := map[string]string{
		"enum":      typ,
		"domain":    typ + "_domain",
		"array":     "int[]",
		"composite": typ + "_row",
	}[keyType]
	for _, pool := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
		for _, stmt := range []string{
			"DROP TABLE IF EXISTS " + q,
			"DROP TYPE IF EXISTS " + typ + "_row CASCADE",
			"DROP TYPE IF EXISTS " + typ + " CASCADE",
			"CREATE TYPE " + typ + " AS ENUM ('a', 'b')",
			"CREATE DOMAIN " + typ + "_domain AS " + typ,
			"CREATE TYPE " + typ + "_row AS (l " + typ + ")",
			"CREATE TABLE " + q + " (k " + column + " PRIMARY KEY, v int)",
		} {
			_, err := pool.Exec(ctx, stmt)
			require.NoError(t, err, stmt)
		}
	}
	require.NoError(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Init())
	require.ErrorContains(t, newTestBlockmapTableTask(q).Build(), "only key columns of base types")
}

// TestBlockmapListenSkipsUntrackedTable puts a table without a primary key
// and without a block list in the publication of blockmap, as a failed
// build can leave it. Its changes must not stop listen.
func TestBlockmapListenSkipsUntrackedTable(t *testing.T) {
	ctx := context.Background()
	q := setupBlockmapTable(t, "bm_listen_untracked", false)
	require.NoError(t, newTestBlockmapTableTask(q).Build())
	other := testSchema + ".bm_no_key"
	t.Cleanup(func() {
		for _, pool := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
			_, _ = pool.Exec(context.Background(), "DROP TABLE IF EXISTS "+other)
		}
	})
	for _, pool := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
		_, err := pool.Exec(ctx, "DROP TABLE IF EXISTS "+other)
		require.NoError(t, err)
		_, err = pool.Exec(ctx, "CREATE TABLE "+other+" (id int, v int)")
		require.NoError(t, err)
		_, err = pool.Exec(ctx, "ALTER PUBLICATION "+pgx.Identifier{config.Get().BlockMap.Publication()}.Sanitize()+" ADD TABLE "+other)
		require.NoError(t, err)
	}
	stop, running := runListen(t)

	_, err := pgCluster.Node2Pool.Exec(ctx, "INSERT INTO "+other+" VALUES (1, 1)")
	require.NoError(t, err)
	_, err = pgCluster.Node2Pool.Exec(ctx, "UPDATE "+q+" SET city = 'changed' WHERE index = 4321")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		differ, _, err := readBlockDiffers(q)
		return err == nil && len(differ) == 1
	}, 30*time.Second, 100*time.Millisecond, "listen did not mark the change after a change of an untracked table")
	require.True(t, running(), "a change of a table without a block list must not stop listen")
	require.NoError(t, stop())
}

// TestBlockmapListenStopsOnKeyChange changes the primary key of a table
// while blockmap listen runs. The block list was built for the old key, so
// the next change of the table must stop listen with a request to build
// again.
func TestBlockmapListenStopsOnKeyChange(t *testing.T) {
	ctx := context.Background()
	q := setupBlockmapTable(t, "bm_listen_key", false)
	require.NoError(t, newTestBlockmapTableTask(q).Build())
	stop, running := runListen(t)

	_, err := pgCluster.Node2Pool.Exec(ctx, "ALTER TABLE "+q+" DROP CONSTRAINT bm_listen_key_pkey, ADD PRIMARY KEY (index, customer_id)")
	require.NoError(t, err)
	_, err = pgCluster.Node2Pool.Exec(ctx, "UPDATE "+q+" SET city = 'changed' WHERE index = 4321")
	require.NoError(t, err)
	require.Eventually(t, func() bool { return !running() }, 30*time.Second, 100*time.Millisecond,
		"listen did not stop after the primary key changed")
	err = stop()
	require.ErrorIs(t, err, blockmap.ErrStaleBlockList)
	require.ErrorContains(t, err, "run blockmap build again")
}

// TestBlockmapQuotedSlotName uses a slot name that starts with a digit,
// which a replication command reads only when the name is quoted. Init,
// build, update, listen and teardown must work with it.
func TestBlockmapQuotedSlotName(t *testing.T) {
	prev := config.Get()
	other := *prev
	other.BlockMap.SlotName = "1bm_slot"
	config.Set(&other)
	defer config.Set(prev)
	q := setupBlockmapTable(t, "bm_quoted_slot", false)
	require.NoError(t, newTestBlockmapTableTask(q).Build())
	_, err := pgCluster.Node2Pool.Exec(context.Background(), "UPDATE "+q+" SET city = 'changed' WHERE index = 4321")
	require.NoError(t, err)
	require.NoError(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Update())
	differ, _ := blockDiffers(t, q)
	require.Len(t, differ, 1, "update must read the slot with the quoted name")

	stop, running := runListen(t)
	_, err = pgCluster.Node2Pool.Exec(context.Background(), "UPDATE "+q+" SET city = 'changed' WHERE index = 77")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		differ, dirty, err := readBlockDiffers(q)
		return err == nil && len(differ) == 2 && dirty[1] == 0
	}, 30*time.Second, 100*time.Millisecond, "listen did not read the slot with the quoted name")
	require.True(t, running(), "listen must still run")
	require.NoError(t, stop())
	require.NoError(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Teardown())
	var slots int
	require.NoError(t, pgCluster.Node2Pool.QueryRow(context.Background(),
		"SELECT count(*) FROM pg_replication_slots WHERE slot_name = '1bm_slot'").Scan(&slots))
	require.Zero(t, slots, "teardown must drop the slot")
}

// TestBlockmapUsesRecordedNames changes the names of the publication and
// the slot in the configuration after init. Build, update and
// teardown-table must use the names that init recorded.
func TestBlockmapUsesRecordedNames(t *testing.T) {
	ctx := context.Background()
	q := setupBlockmapTable(t, "bm_other_names", false)
	prev := config.Get()
	other := *prev
	other.BlockMap.PublicationName = "bm_some_other_pub"
	other.BlockMap.SlotName = "bm_some_other_slot"
	config.Set(&other)
	defer config.Set(prev)

	_, table, _ := strings.Cut(q, ".")
	inPub := func() bool {
		var in bool
		require.NoError(t, pgCluster.Node1Pool.QueryRow(ctx,
			"SELECT EXISTS (SELECT 1 FROM pg_publication_tables WHERE pubname = $1 AND tablename = $2)",
			prev.BlockMap.Publication(), table).Scan(&in))
		return in
	}
	require.NoError(t, newTestBlockmapTableTask(q).Build())
	require.True(t, inPub(), "build must add the table to the recorded publication")
	require.NoError(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Update())
	require.NoError(t, newTestBlockmapTableTask(q).TeardownTable())
	require.False(t, inPub(), "teardown-table must take the table out of the recorded publication")
}

// TestBlockmapToastKeyMoves checks an update that changes one column of a
// composite key while the other key column is stored out of line and does
// not change. The row moves to another block, so both blocks must differ.
func TestBlockmapToastKeyMoves(t *testing.T) {
	ctx := context.Background()
	q := testSchema + ".bm_toast_move"
	cleanupBlockmap(t, q)
	for _, pool := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
		_, err := pool.Exec(ctx, "CREATE TABLE "+q+" (a int, b text, v int, PRIMARY KEY (a, b))")
		require.NoError(t, err)
		_, err = pool.Exec(ctx, "ALTER TABLE "+q+" ALTER COLUMN b SET STORAGE EXTERNAL")
		require.NoError(t, err)
		_, err = pool.Exec(ctx, "INSERT INTO "+q+" SELECT g, repeat('x', 2100), g FROM generate_series(1, 100) g")
		require.NoError(t, err)
	}
	require.NoError(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Init())
	task := newTestBlockmapTableTask(q)
	task.BlockSize = 10
	require.NoError(t, task.Build())

	_, err := pgCluster.Node2Pool.Exec(ctx, "UPDATE "+q+" SET a = 150 WHERE a = 5")
	require.NoError(t, err)
	require.NoError(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Update())
	differ, dirty := blockDiffers(t, q)
	require.Len(t, differ, 2, "the block that the row left and the block that it joined must differ")
	require.Equal(t, []int64{0, 0}, dirty)
}

// TestBlockmapRefusesRewrittenTable rewrites a table on both nodes with a
// change of a column type and back. The values change without a change in
// the slot, so the block list must be refused.
func TestBlockmapRefusesRewrittenTable(t *testing.T) {
	ctx := context.Background()
	q := testSchema + ".bm_rewrite"
	cleanupBlockmap(t, q)
	for _, pool := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
		_, err := pool.Exec(ctx, "CREATE TABLE "+q+" (id int PRIMARY KEY, v numeric(10,2))")
		require.NoError(t, err)
		_, err = pool.Exec(ctx, "INSERT INTO "+q+" SELECT g, g + 0.25 FROM generate_series(1, 100) g")
		require.NoError(t, err)
	}
	require.NoError(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Init())
	require.NoError(t, newTestBlockmapTableTask(q).Build())
	_, err := pgCluster.Node2Pool.Exec(ctx, "ALTER TABLE "+q+" ALTER COLUMN v TYPE numeric(10,0)")
	require.NoError(t, err)
	_, err = pgCluster.Node2Pool.Exec(ctx, "ALTER TABLE "+q+" ALTER COLUMN v TYPE numeric(10,2)")
	require.NoError(t, err)
	err = newTestBlockmapTask([]string{serviceN1, serviceN2}).Update()
	require.ErrorIs(t, err, blockmap.ErrStaleBlockList)
}

// showOtherClaim shows the claim name in the application_name of a session
// of node 2, as another ACE command does. The returned function ends it.
func showOtherClaim(t *testing.T, name string) func() {
	t.Helper()
	ctx := context.Background()
	conn, err := pgCluster.Node2Pool.Acquire(ctx)
	require.NoError(t, err)
	var once sync.Once
	end := func() {
		once.Do(func() {
			if _, err := conn.Exec(context.Background(), "SELECT pg_catalog.set_config('application_name', '', false)"); err != nil {
				t.Errorf("failed to clear the application_name: %v", err)
			}
			conn.Release()
		})
	}
	t.Cleanup(end)
	_, err = conn.Exec(ctx, "SELECT pg_catalog.set_config('application_name', $1, false)", name)
	require.NoError(t, err)
	return end
}

// TestBlockmapClaims runs blockmap commands while a session of another
// blockmap command shows its claim on node 2. A command must stop before it
// changes anything when that claim conflicts with its own, and run when it
// does not.
func TestBlockmapClaims(t *testing.T) {
	q := setupBlockmapTable(t, "bm_claims", false)
	require.NoError(t, newTestBlockmapTableTask(q).Build())
	all := []string{serviceN1, serviceN2}

	// A build that replaces a block list shows bu.
	end := showOtherClaim(t, "ace bmap build bu 0123456789ab")
	require.ErrorIs(t, newTestBlockmapTableTask(q).Build(), utils.ErrTableBusy)
	require.ErrorIs(t, newTestBlockmapTask(all).Update(), utils.ErrTableBusy)
	require.ErrorIs(t, newTestBlockmapTableTask(q).TeardownTable(), utils.ErrTableBusy)
	end()

	// A build of new tables only shows b: update runs next to it.
	end = showOtherClaim(t, "ace bmap build b 0123456789ab")
	require.ErrorIs(t, newTestBlockmapTableTask(q).Build(), utils.ErrTableBusy)
	require.NoError(t, newTestBlockmapTask(all).Update())
	end()

	// update shows u: a build that replaces a block list stops.
	end = showOtherClaim(t, "ace bmap update u 0123456789ab")
	require.ErrorIs(t, newTestBlockmapTableTask(q).Build(), utils.ErrTableBusy)
	end()

	// A stream shows s: teardown-table stops; update only hashes the dirty
	// blocks again.
	end = showOtherClaim(t, "ace bmap listen s 0123456789ab")
	require.ErrorIs(t, newTestBlockmapTableTask(q).TeardownTable(), utils.ErrTableBusy)
	require.Equal(t, 1, metadataRows(t, q), "a refused teardown-table must keep the block list")
	require.NoError(t, newTestBlockmapTask(all).Update())
	end()

	// x is in the way of every command.
	end = showOtherClaim(t, "ace bmap teardown-table x 0123456789ab")
	require.ErrorIs(t, newTestBlockmapTask(all).Update(), utils.ErrTableBusy)
	require.ErrorIs(t, newTestBlockmapTableTask(q).Build(), utils.ErrTableBusy)
	_, err := newTestBlockmapTableTask(q).Narrow()
	require.ErrorIs(t, err, utils.ErrTableBusy)
	end()

	// A claim of another form is in the way of every command.
	end = showOtherClaim(t, "ace bmap listen w* 0123456789ab")
	require.ErrorIs(t, newTestBlockmapTask(all).Update(), utils.ErrTableBusy)
	_, err = newTestBlockmapTableTask(q).Narrow()
	require.ErrorIs(t, err, utils.ErrTableBusy)
	end()
	require.NoError(t, newTestBlockmapTask(all).Update())
}

// TestBlockmapClaimSurvivesIdleTimeout runs listen while the role of the
// test has a short idle_session_timeout. The sessions that show the claim of
// listen stay idle, but the server must not end them: the claim must stay.
func TestBlockmapClaimSurvivesIdleTimeout(t *testing.T) {
	ctx := context.Background()
	q := setupBlockmapTable(t, "bm_idle_claim", false)
	require.NoError(t, newTestBlockmapTableTask(q).Build())
	_, err := pgCluster.Node2Pool.Exec(ctx, "ALTER ROLE CURRENT_USER SET idle_session_timeout = '1s'")
	require.NoError(t, err)
	t.Cleanup(func() {
		if _, err := pgCluster.Node2Pool.Exec(context.Background(), "ALTER ROLE CURRENT_USER RESET idle_session_timeout"); err != nil {
			t.Errorf("failed to reset idle_session_timeout: %v", err)
		}
	})
	startListen(t, time.Hour)
	// The server ends a session that is idle for one second, so a session
	// that is three seconds old shows that the server keeps it.
	require.Eventually(t, func() bool {
		var claims int
		_ = pgCluster.Node2Pool.QueryRow(ctx,
			"SELECT count(*) FROM pg_stat_activity WHERE application_name LIKE 'ace bmap listen s %' "+
				"AND backend_start < now() - interval '3 seconds'").Scan(&claims)
		return claims > 0
	}, 30*time.Second, 100*time.Millisecond, "the server ended the idle sessions that show the claim of listen")
}

// TestBlockmapRefusesUnloggedTable builds a block list of a table that is
// logged on node 1 and unlogged on node 2. Build must refuse it before it
// puts the table in the publication of any node.
func TestBlockmapRefusesUnloggedTable(t *testing.T) {
	ctx := context.Background()
	q := testSchema + ".bm_unlogged"
	cleanupBlockmap(t, q)
	for i, pool := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
		kind := []string{"TABLE", "UNLOGGED TABLE"}[i]
		_, err := pool.Exec(ctx, "DROP TABLE IF EXISTS "+q)
		require.NoError(t, err)
		_, err = pool.Exec(ctx, "CREATE "+kind+" "+q+" (id int PRIMARY KEY, v int)")
		require.NoError(t, err)
	}
	require.NoError(t, newTestBlockmapTask([]string{serviceN1, serviceN2}).Init())
	require.ErrorContains(t, newTestBlockmapTableTask(q).Build(), "only logged tables")
	var inPub bool
	require.NoError(t, pgCluster.Node1Pool.QueryRow(ctx,
		"SELECT EXISTS (SELECT 1 FROM pg_publication_tables WHERE pubname = $1 AND schemaname = $2 AND tablename = 'bm_unlogged')",
		config.Get().BlockMap.Publication(), testSchema).Scan(&inPub))
	require.False(t, inPub, "a refused build must not change the publication of node 1")
}
