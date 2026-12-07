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
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests of mtree table-diff on a node where mtree listen holds the
// table. The listen task only holds the tables and does not read the slot:
// the test does what an apply transaction of listen does.

// holdAsListen holds table on both nodes as mtree listen does, until the
// end of the test.
func (h *holdEnv) holdAsListen(table string) func() {
	h.t.Helper()
	listen := h.task(table, "listen")
	require.NoError(h.t, listen.Validate())
	require.NoError(h.t, listen.HoldTables())
	h.t.Cleanup(listen.ReleaseTables)
	return listen.ReleaseTables
}

// treeTable returns the quoted name of the tree table of table.
func treeTable(table string) string {
	return pgx.Identifier{config.Get().MTree.Schema, fmt.Sprintf("ace_mtree_%s_%s", testSchema, table)}.Sanitize()
}

// leafOf returns the position of the leaf that holds key id of table on a
// node.
func (h *holdEnv) leafOf(pool *pgxpool.Pool, table string, id int) int64 {
	h.t.Helper()
	var pos int64
	require.NoError(h.t, pool.QueryRow(h.ctx, fmt.Sprintf( // nosemgrep
		`SELECT node_position FROM %s WHERE node_level = 0 AND range_start <= $1
			ORDER BY range_start DESC LIMIT 1`, treeTable(table)), id).Scan(&pos))
	return pos
}

// leafState is what a test checks in the row of a leaf.
type leafState struct {
	dirty   bool
	inserts int64
	hash    []byte
}

// leaf returns the state of the leaf at pos of table on a node.
func (h *holdEnv) leaf(pool *pgxpool.Pool, table string, pos int64) leafState {
	h.t.Helper()
	var s leafState
	require.NoError(h.t, pool.QueryRow(h.ctx, fmt.Sprintf( // nosemgrep
		`SELECT dirty, inserts_since_tree_update, leaf_hash FROM %s WHERE node_level = 0 AND node_position = $1`,
		treeTable(table)), pos).Scan(&s.dirty, &s.inserts, &s.hash))
	return s
}

// markApplied does on a node what an apply transaction of mtree listen
// does for one insert in the leaf at pos: it marks the leaf dirty and adds
// to its insert counter.
func markApplied(ctx context.Context, db execer, table string, pos int64) error {
	_, err := db.Exec(ctx, fmt.Sprintf( // nosemgrep
		`UPDATE %s SET dirty = true, inserts_since_tree_update = inserts_since_tree_update + 1
			WHERE node_level = 0 AND node_position = $1`, treeTable(table)), pos)
	return err
}

// waitBlockedBy waits until a session on the node waits for a lock that
// the session pid holds, and returns its PID.
func (h *holdEnv) waitBlockedBy(pool *pgxpool.Pool, pid int, what string) int {
	h.t.Helper()
	var blocked int
	require.Eventually(h.t, func() bool {
		err := pool.QueryRow(h.ctx, `SELECT pid FROM pg_stat_activity
			WHERE $1 = ANY(pg_blocking_pids(pid)) LIMIT 1`, pid).Scan(&blocked)
		return err == nil
	}, 30*time.Second, 50*time.Millisecond, what)
	return blocked
}

// TestMtreeDiffUnderListenApplyFirst checks that a leaf transaction of the
// diff that waits for the row lock of an apply transaction hashes the rows
// of the leaf after the apply commits, and keeps the counters of the apply.
func TestMtreeDiffUnderListenApplyFirst(t *testing.T) {
	const table = "mtree_ul_apply"
	h := newHoldEnv(t, table)
	h.holdAsListen(table)
	name := pgx.Identifier{testSchema, table}.Sanitize()
	n1, n2 := h.env.N1Pool, h.env.N2Pool
	pos := h.leafOf(n1, table, 150)
	require.Equal(t, pos, h.leafOf(n2, table, 150))

	// The same change on both nodes, so that the trees must match after the
	// diff. On n2 it is applied before the diff starts.
	execOK(t, h.ctx, n2, "UPDATE "+name+" SET v = 'changed' WHERE id = 150") // nosemgrep
	require.NoError(t, markApplied(h.ctx, n2, table, pos))

	// On n1 an earlier apply marked the leaf dirty, so the diff hashes it,
	// and the next apply holds the row lock of the leaf while the diff
	// starts.
	require.NoError(t, markApplied(h.ctx, n1, table, pos))
	apply, err := n1.Begin(h.ctx)
	require.NoError(t, err)
	defer apply.Rollback(context.Background())                                     //nolint:errcheck
	_, err = apply.Exec(h.ctx, "UPDATE "+name+" SET v = 'changed' WHERE id = 150") // nosemgrep
	require.NoError(t, err)
	require.NoError(t, markApplied(h.ctx, apply, table, pos))
	var applyPID int
	require.NoError(t, apply.QueryRow(h.ctx, "SELECT pg_backend_pid()").Scan(&applyPID))

	diff := h.checked(table, "diff")
	done := make(chan error, 1)
	go func() { done <- diff.DiffMtree() }()
	t.Cleanup(func() {
		_ = apply.Rollback(context.Background())
		<-done
	})

	h.waitBlockedBy(n1, applyPID, "the leaf transaction of the diff should wait for the apply")
	require.NoError(t, apply.Commit(h.ctx))
	require.NoError(t, <-done)
	done <- nil

	got1, got2 := h.leaf(n1, table, pos), h.leaf(n2, table, pos)
	assert.False(t, got1.dirty, "the hash of n1 includes the change, so the leaf is not dirty")
	assert.Equal(t, int64(2), got1.inserts, "the diff keeps the counters that the applies added")
	assert.Equal(t, got2.hash, got1.hash, "the leaf of n1 must be hashed after the apply commits")
	for pair, n := range diff.DiffResult.Summary.DiffRowsCount {
		assert.Zero(t, n, "no differences between %s", pair)
	}
	assert.Empty(t, diff.DiffResult.Summary.StaleBlocksRefreshed)
}

// TestMtreeDiffUnderListenDiffFirst checks that an apply that waits for the
// row lock of a leaf transaction of the diff marks the leaf dirty again
// after the diff commits.
func TestMtreeDiffUnderListenDiffFirst(t *testing.T) {
	const table = "mtree_ul_diff"
	h := newHoldEnv(t, table)
	h.holdAsListen(table)
	name := pgx.Identifier{testSchema, table}.Sanitize()
	n1 := h.env.N1Pool
	pos := h.leafOf(n1, table, 150)
	require.NoError(t, markApplied(h.ctx, n1, table, pos))

	diff := h.checked(table, "diff")

	// A lock of the table stops the leaf transaction after it locks the
	// row of the leaf, when it reads the rows of the leaf.
	tableLock, err := n1.Begin(h.ctx)
	require.NoError(t, err)
	defer tableLock.Rollback(context.Background())                                 //nolint:errcheck
	_, err = tableLock.Exec(h.ctx, "LOCK TABLE "+name+" IN ACCESS EXCLUSIVE MODE") // nosemgrep
	require.NoError(t, err)
	var lockPID int
	require.NoError(t, tableLock.QueryRow(h.ctx, "SELECT pg_backend_pid()").Scan(&lockPID))

	done := make(chan error, 1)
	go func() { done <- diff.DiffMtree() }()
	applied := make(chan error, 1)
	t.Cleanup(func() {
		_ = tableLock.Rollback(context.Background())
		<-done
	})

	diffPID := h.waitBlockedBy(n1, lockPID, "the leaf transaction of the diff should wait for the lock of the table")
	go func() { applied <- markApplied(h.ctx, n1, table, pos) }()
	h.waitBlockedBy(n1, diffPID, "the apply should wait for the row lock of the leaf transaction")

	require.NoError(t, tableLock.Rollback(h.ctx))
	require.NoError(t, <-done)
	done <- nil
	require.NoError(t, <-applied)

	got := h.leaf(n1, table, pos)
	assert.True(t, got.dirty, "the apply after the lock of the diff must leave the leaf dirty")
	assert.Equal(t, int64(2), got.inserts, "the diff keeps the counters")
}

// TestMtreeDiffUnderListenNoSplit checks that the diff does not split a
// leaf with many inserts while mtree listen holds the table, that the leaf
// stays dirty with its counters, and that mtree update splits it later.
func TestMtreeDiffUnderListenNoSplit(t *testing.T) {
	const table = "mtree_ul_split"
	h := newHoldEnv(t, table)
	release := h.holdAsListen(table)
	name := pgx.Identifier{testSchema, table}.Sanitize()
	tree := treeTable(table)

	leaves := func(pool *pgxpool.Pool) int {
		var n int
		require.NoError(t, pool.QueryRow(h.ctx, "SELECT count(*) FROM "+tree+" WHERE node_level = 0").Scan(&n)) // nosemgrep
		return n
	}
	before := leaves(h.env.N1Pool)
	var last int64
	for _, pool := range h.pools {
		execOK(t, h.ctx, pool, "INSERT INTO "+name+" SELECT g, 'v'||g FROM generate_series(301, 500) g")                                              // nosemgrep
		require.NoError(t, pool.QueryRow(h.ctx, "SELECT max(node_position) FROM "+tree+" WHERE node_level = 0").Scan(&last))                          // nosemgrep
		execOK(t, h.ctx, pool, "UPDATE "+tree+" SET dirty = true, inserts_since_tree_update = 200 WHERE node_level = 0 AND node_position = $1", last) // nosemgrep
	}

	require.NoError(t, h.checked(table, "diff").DiffMtree())
	for _, pool := range h.pools {
		assert.Equal(t, before, leaves(pool), "the diff must not split leaves next to mtree listen")
		got := h.leaf(pool, table, last)
		assert.True(t, got.dirty, "a leaf with enough inserts for a split stays dirty")
		assert.Equal(t, int64(200), got.inserts, "the diff keeps the counters")
	}

	release()
	update := h.checked(table, "update")
	update.NoCDC = true
	require.NoError(t, update.UpdateMtree(true))
	for _, pool := range h.pools {
		assert.Greater(t, leaves(pool), before, "mtree update must split the leaf")
		var withInserts int
		require.NoError(t, pool.QueryRow(h.ctx, "SELECT count(*) FROM "+tree+" WHERE node_level = 0 AND inserts_since_tree_update > 0").Scan(&withInserts)) // nosemgrep
		assert.Zero(t, withInserts)
	}
}

// TestMtreeDiffUnderListenTableChanged checks that a change of the non-key
// columns stops the diff before the comparison with exit code 3 while
// mtree listen holds the table, and that the tree is not changed.
func TestMtreeDiffUnderListenTableChanged(t *testing.T) {
	const table = "mtree_ul_shape"
	h := newHoldEnv(t, table)
	h.holdAsListen(table)
	name := pgx.Identifier{testSchema, table}.Sanitize()
	for _, pool := range h.pools {
		execOK(t, h.ctx, pool, "ALTER TABLE "+name+" ADD COLUMN w INT") // nosemgrep
	}

	diff := h.checked(table, "diff")
	err := diff.DiffMtree()
	require.Error(t, err)
	var withCode interface{ ExitCode() int }
	require.True(t, errors.As(err, &withCode), "want an error with an exit code, got: %v", err)
	assert.Equal(t, utils.ExitIncomplete, withCode.ExitCode())
	assert.Contains(t, err.Error(), "mtree update")
	for _, pool := range h.pools {
		var dirty int
		require.NoError(t, pool.QueryRow(h.ctx, "SELECT count(*) FROM "+treeTable(table)+" WHERE node_level = 0 AND dirty").Scan(&dirty)) // nosemgrep
		assert.Zero(t, dirty, "the tree must not be changed")
	}
}
