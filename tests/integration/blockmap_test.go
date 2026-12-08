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
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/internal/consistency/blockmap"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/config"
	"github.com/stretchr/testify/require"
)

// newTestBlockmapTask returns a blockmap task for the test cluster.
func newTestBlockmapTask(nodes []string) *blockmap.Task {
	env := newSpockEnv()
	task := blockmap.NewTask()
	task.ClusterName = env.ClusterName
	task.DBName = env.DBName
	task.Nodes = strings.Join(nodes, ",")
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
	_, err = other.Exec(ctx, "SELECT pg_catalog.set_config('application_name', 'ace bmap update w* 0123456789ab', false)")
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
