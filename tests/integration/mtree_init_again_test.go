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
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/internal/consistency/mtree"
	"github.com/pgedge/ace/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// cdcState is what mtree init would reset on a node: the tables of the
// publication, the replication slot and the tables that CDC tracks.
type cdcState struct {
	PubTables []string
	SlotLSN   string
	Tracked   []string
}

// cdcState returns the CDC state of the node of pool.
func (h *holdEnv) cdcState(pool *pgxpool.Pool) cdcState {
	h.t.Helper()
	cfg := config.Cfg.MTree.CDC
	var st cdcState
	require.NoError(h.t, pool.QueryRow(h.ctx, `SELECT coalesce(array_agg(schemaname || '.' || tablename ORDER BY schemaname, tablename), '{}')
		FROM pg_publication_tables WHERE pubname = $1`, cfg.PublicationName).Scan(&st.PubTables))
	require.NoError(h.t, pool.QueryRow(h.ctx, `SELECT coalesce(confirmed_flush_lsn::text, '') || '/' || coalesce(restart_lsn::text, '')
		FROM pg_replication_slots WHERE slot_name = $1`, cfg.SlotName).Scan(&st.SlotLSN))
	meta := pgx.Identifier{config.Cfg.MTree.Schema, "ace_cdc_metadata"}.Sanitize()
	require.NoError(h.t, pool.QueryRow(h.ctx, "SELECT tables FROM "+meta+" WHERE publication_name = $1", // nosemgrep
		cfg.PublicationName).Scan(&st.Tracked))
	return st
}

// schemaExists reports whether the schema of ACE exists on the node of
// pool.
func (h *holdEnv) schemaExists(pool *pgxpool.Pool) bool {
	var ok bool
	require.NoError(h.t, pool.QueryRow(h.ctx, "SELECT to_regnamespace($1) IS NOT NULL",
		pgx.Identifier{config.Cfg.MTree.Schema}.Sanitize()).Scan(&ok))
	return ok
}

// TestMtreeInitRefusesInitialisedNode checks that mtree init on a node that
// already has the schema of ACE stops with an error and changes nothing:
// the publication, the replication slot and the list of tracked tables stay
// as they were. A node where init did not run is not changed either, and
// after mtree teardown, mtree init works.
func TestMtreeInitRefusesInitialisedNode(t *testing.T) {
	h := newHoldEnv(t, "mtree_init_again")
	n2 := h.env.ServiceN2

	before := []cdcState{h.cdcState(h.env.N1Pool), h.cdcState(h.env.N2Pool)}
	require.NotEmpty(t, before[0].Tracked)

	err := h.task("mtree_init_again", "init").MtreeInit()
	require.ErrorIs(t, err, mtree.ErrAlreadyInitialised)
	assert.Contains(t, err.Error(), "mtree teardown")
	assert.Equal(t, before[0], h.cdcState(h.env.N1Pool))
	assert.Equal(t, before[1], h.cdcState(h.env.N2Pool))

	// n2 is clean, n1 is not: init of both refuses n1 and does not touch n2.
	require.NoError(t, h.task("mtree_init_again", "teardown", n2).MtreeTeardown())
	require.False(t, h.schemaExists(h.env.N2Pool))
	err = h.task("mtree_init_again", "init").MtreeInit()
	require.ErrorIs(t, err, mtree.ErrAlreadyInitialised)
	assert.False(t, h.schemaExists(h.env.N2Pool))
	assert.Equal(t, before[0], h.cdcState(h.env.N1Pool))

	require.NoError(t, h.task("mtree_init_again", "teardown").MtreeTeardown())
	require.NoError(t, h.task("mtree_init_again", "init").MtreeInit())
	for _, pool := range h.pools {
		assert.True(t, h.schemaExists(pool))
	}
}

// TestMtreeInitLaterConflictKeepsEarlierNodes checks the error of mtree init
// when another init makes the schema of a node after the check at the start:
// it says that nothing was changed on that node, and the nodes before it
// keep what init created. A transaction that has created the schema on n2
// and not committed yet is not seen by the check, and the CREATE SCHEMA of
// init on n2 waits for it.
func TestMtreeInitLaterConflictKeepsEarlierNodes(t *testing.T) {
	h := newHoldEnv(t, "mtree_init_race")
	require.NoError(t, h.task("mtree_init_race", "teardown").MtreeTeardown())
	for _, pool := range h.pools {
		require.False(t, h.schemaExists(pool))
	}

	tx, err := h.env.N2Pool.Begin(h.ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(h.ctx) }()
	schema := pgx.Identifier{config.Cfg.MTree.Schema}.Sanitize()
	_, err = tx.Exec(h.ctx, "CREATE SCHEMA "+schema) // nosemgrep
	require.NoError(t, err)
	_, err = tx.Exec(h.ctx, "COMMENT ON SCHEMA "+schema+" IS '"+queries.AceSchemaComment+"'") // nosemgrep
	require.NoError(t, err)
	var txPID int
	require.NoError(t, tx.QueryRow(h.ctx, "SELECT pg_backend_pid()").Scan(&txPID))

	done := make(chan error, 1)
	go func() { done <- h.task("mtree_init_race", "init").MtreeInit() }()
	require.Eventually(t, func() bool {
		var waiting int
		err := h.env.N2Pool.QueryRow(h.ctx, `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock' AND pid <> $1`, txPID).Scan(&waiting)
		return err == nil && waiting > 0
	}, 30*time.Second, 100*time.Millisecond, "mtree init does not wait for the schema on n2")
	require.NoError(t, tx.Commit(h.ctx))

	err = <-done
	require.ErrorIs(t, err, mtree.ErrAlreadyInitialised)
	assert.Contains(t, err.Error(), "nothing was changed on this node")
	assert.Contains(t, err.Error(), h.env.ServiceN2)
	assert.True(t, h.schemaExists(h.env.N1Pool))
	assert.NotEqual(t, "/", h.cdcState(h.env.N1Pool).SlotLSN)

	require.NoError(t, h.task("mtree_init_race", "teardown").MtreeTeardown())
}
