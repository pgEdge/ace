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
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/internal/consistency/claim"
	"github.com/pgedge/ace/internal/consistency/mtree"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// mtreeAppName starts the application_name of every session of an mtree
// command.
const mtreeAppName = claim.Prefix + "mtree "

// holdEnv is a table with a Merkle tree on n1 and n2 for the tests of the
// hold of a table by an mtree command.
type holdEnv struct {
	t      *testing.T
	ctx    context.Context
	env    *testEnv
	pools  []*pgxpool.Pool
	tables []string
}

// newHoldEnv creates the tables on both nodes, runs mtree init and builds a
// tree on each table. The cleanup removes the trees with teardown --force
// and drops the tables.
func newHoldEnv(t *testing.T, tables ...string) *holdEnv {
	t.Helper()
	h := &holdEnv{t: t, ctx: context.Background(), env: newSpockEnv(), tables: tables}
	h.pools = []*pgxpool.Pool{h.env.N1Pool, h.env.N2Pool}
	for _, table := range tables {
		name := pgx.Identifier{testSchema, table}.Sanitize()
		for _, pool := range h.pools {
			execOK(t, h.ctx, pool, "CREATE TABLE IF NOT EXISTS "+name+" (id INT PRIMARY KEY, v TEXT)")     // nosemgrep
			execOK(t, h.ctx, pool, "INSERT INTO "+name+" SELECT g, 'v'||g FROM generate_series(1, 300) g") // nosemgrep
		}
	}
	t.Cleanup(func() {
		td := h.task(tables[0], "teardown")
		td.Force = true
		assert.NoError(t, td.MtreeTeardown())
		for _, table := range tables {
			for _, pool := range h.pools {
				execOK(t, h.ctx, pool, "DROP TABLE IF EXISTS "+pgx.Identifier{testSchema, table}.Sanitize()) // nosemgrep
			}
		}
	})
	require.NoError(t, h.task(tables[0], "init").MtreeInit())
	for _, table := range tables {
		b := h.task(table, "build")
		require.NoError(t, b.RunChecks(false))
		require.NoError(t, b.BuildMtree())
	}
	return h
}

// task returns an mtree task of mode on table and both nodes.
func (h *holdEnv) task(table, mode string, nodes ...string) *mtree.MerkleTreeTask {
	if len(nodes) == 0 {
		nodes = []string{h.env.ServiceN1, h.env.ServiceN2}
	}
	task := h.env.newMerkleTreeTask(h.t, testSchema+"."+table, nodes)
	task.BlockSize = 100
	task.OverrideBlockSize = true
	task.Mode = mode
	return task
}

// with returns the environment for the subtest t, so that a failed check
// stops t and not its parent.
func (h *holdEnv) with(t *testing.T) *holdEnv {
	c := *h
	c.t = t
	return &c
}

// checked returns a task of mode on table that passed the checks.
func (h *holdEnv) checked(table, mode string, nodes ...string) *mtree.MerkleTreeTask {
	task := h.task(table, mode, nodes...)
	require.NoError(h.t, task.RunChecks(false))
	return task
}

// claims returns the number of sessions of mtree commands on a node whose
// application_name claims table, or every tracked table if table is "".
func (h *holdEnv) claims(pool *pgxpool.Pool, table string) int {
	var n int
	q := `SELECT count(*) FROM pg_stat_activity
		WHERE datname = current_database() AND starts_with(application_name, $1)
			AND split_part(application_name, ' ', 4) IN ('w' || to_regclass($2)::oid::text, 'w' || to_regclass($2)::oid::text || '*')`
	args := []any{mtreeAppName, pgx.Identifier{testSchema, table}.Sanitize()}
	if table == "" {
		q = `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND starts_with(application_name, $1)
				AND split_part(application_name, ' ', 4) LIKE '%*'`
		args = args[:1]
	}
	require.NoError(h.t, pool.QueryRow(h.ctx, q, args...).Scan(&n))
	return n
}

// claimPID returns the PID of the session on a node that claims table, or
// every tracked table if table is "".
func (h *holdEnv) claimPID(pool *pgxpool.Pool, table string) int {
	var pid int
	q := `SELECT pid FROM pg_stat_activity
		WHERE datname = current_database() AND starts_with(application_name, $1)
			AND split_part(application_name, ' ', 4) = 'w' || to_regclass($2)::oid::text`
	args := []any{mtreeAppName, pgx.Identifier{testSchema, table}.Sanitize()}
	if table == "" {
		q = `SELECT pid FROM pg_stat_activity
			WHERE datname = current_database() AND starts_with(application_name, $1)
				AND split_part(application_name, ' ', 4) = 'w*'`
		args = args[:1]
	}
	require.NoError(h.t, pool.QueryRow(h.ctx, q, args...).Scan(&pid))
	return pid
}

// requireClaims checks that want sessions on every node claim table. The
// sessions of a command that just ended can stay in pg_stat_activity for a
// short time, so it waits a little for them to go away.
func (h *holdEnv) requireClaims(table string, want int) {
	h.t.Helper()
	for _, pool := range h.pools {
		require.Eventually(h.t, func() bool {
			var n int
			err := pool.QueryRow(h.ctx, `SELECT count(*) FROM pg_stat_activity
				WHERE datname = current_database() AND starts_with(application_name, $1)
					AND split_part(application_name, ' ', 4) IN ('w' || to_regclass($2)::oid::text, 'w' || to_regclass($2)::oid::text || '*')`,
				mtreeAppName, pgx.Identifier{testSchema, table}.Sanitize()).Scan(&n)
			return err == nil && n == want
		}, 5*time.Second, 100*time.Millisecond, "want %d sessions that claim %s", want, table)
	}
}

// otherSession returns a connection to pool whose application_name is
// name, as a session of another mtree command, and its PID. The cleanup of
// the test gives the connection back.
func (h *holdEnv) otherSession(pool *pgxpool.Pool, name string) int {
	h.t.Helper()
	conn, err := pool.Acquire(h.ctx)
	require.NoError(h.t, err)
	h.t.Cleanup(func() {
		_, err := conn.Exec(context.Background(), "RESET application_name")
		assert.NoError(h.t, err)
		conn.Release()
	})
	_, err = conn.Exec(h.ctx, "SELECT set_config('application_name', $1, false)", name)
	require.NoError(h.t, err)
	var pid int
	require.NoError(h.t, conn.QueryRow(h.ctx, "SELECT pg_backend_pid()").Scan(&pid))
	return pid
}

// oid returns the OID of table on a node.
func (h *holdEnv) oid(pool *pgxpool.Pool, table string) uint32 {
	var oid uint32
	require.NoError(h.t, pool.QueryRow(h.ctx, "SELECT to_regclass($1)::oid",
		pgx.Identifier{testSchema, table}.Sanitize()).Scan(&oid))
	return oid
}

// requireBusy checks that err says the table is busy on node and names the
// command that holds it.
func requireBusy(t *testing.T, err error, node, holderCommand string) *utils.TableBusyError {
	t.Helper()
	require.Error(t, err)
	require.True(t, errors.Is(err, utils.ErrTableBusy), "want a busy table, got: %v", err)
	var busy *utils.TableBusyError
	require.True(t, errors.As(err, &busy))
	assert.Equal(t, node, busy.Node)
	assert.Equal(t, utils.ExitTableBusy, busy.ExitCode())
	require.NotNil(t, busy.Holder)
	assert.NotZero(t, busy.Holder.BackendPID)
	if holderCommand != "" {
		assert.Equal(t, holderCommand, busy.Holder.Command)
		assert.Contains(t, err.Error(), "pg_terminate_backend")
	}
	return busy
}

// TestMtreeTableHold checks that an mtree command stops at once, with the
// error of a busy table that names the holder, when another command holds
// its table, and that the holder releases the table at its end.
func TestMtreeTableHold(t *testing.T) {
	h := newHoldEnv(t, "mtree_hold_a", "mtree_hold_b")
	n1, n2 := h.env.ServiceN1, h.env.ServiceN2

	holder := h.checked("mtree_hold_a", "update")
	require.NoError(t, holder.HoldTables())
	// The release below checks its result; this one runs if a check stops
	// the test before it, and does nothing after it.
	t.Cleanup(holder.ReleaseTables)
	// One session on each node claims the table.
	for _, pool := range h.pools {
		assert.Equal(t, 1, h.claims(pool, "mtree_hold_a"))
	}

	t.Run("CommandsStop", func(t *testing.T) {
		h := h.with(t)
		requireBusy(t, h.checked("mtree_hold_a", "update").UpdateMtree(true), n1, "mtree update")
		requireBusy(t, h.checked("mtree_hold_a", "diff").DiffMtree(), n1, "mtree update")
		requireBusy(t, h.checked("mtree_hold_a", "build").BuildMtree(), n1, "mtree update")
		requireBusy(t, h.task("mtree_hold_a", "teardown-table").MtreeTeardownTable(), n1, "mtree update")
		requireBusy(t, h.task("mtree_hold_a", "teardown").MtreeTeardown(), n1, "mtree update")
		// The stopped commands keep no claim.
		h.requireClaims("mtree_hold_a", 1)
	})

	t.Run("OtherTableRuns", func(t *testing.T) {
		h := h.with(t)
		// The drain of the update would change the tree of the held
		// table, so it is skipped on every node.
		u := h.checked("mtree_hold_b", "update")
		require.NoError(t, u.UpdateMtree(true))
		assert.ElementsMatch(t, []string{n1, n2}, u.CDCSkippedNodes)
		// The holder keeps its table.
		h.requireClaims("mtree_hold_a", 1)
	})

	// The release clears the claim before it closes the connections, so
	// no claim is left at once.
	holder.ReleaseTables()
	for _, pool := range h.pools {
		assert.Equal(t, 0, h.claims(pool, "mtree_hold_a"))
	}
	u := h.checked("mtree_hold_a", "update")
	require.NoError(t, u.UpdateMtree(true))
	assert.Empty(t, u.CDCSkippedNodes)
	d := h.checked("mtree_hold_a", "diff")
	require.NoError(t, d.DiffMtree())
	assert.NoError(t, d.IncompleteError())

	t.Run("TeardownStopsDuringFirstBuild", func(t *testing.T) {
		h := h.with(t)
		// A table without a tree, as at the start of its first build.
		name := pgx.Identifier{testSchema, "mtree_hold_first"}.Sanitize()
		for _, pool := range h.pools {
			execOK(t, h.ctx, pool, "CREATE TABLE IF NOT EXISTS "+name+" (id INT PRIMARY KEY, v TEXT)") // nosemgrep
		}
		defer func() {
			for _, pool := range h.pools {
				execOK(t, h.ctx, pool, "DROP TABLE IF EXISTS "+name) // nosemgrep
			}
		}()
		build := h.task("mtree_hold_first", "build")
		require.NoError(t, build.Validate())
		require.NoError(t, build.HoldTables())
		defer build.ReleaseTables()
		requireBusy(t, h.task("mtree_hold_a", "teardown").MtreeTeardown(), n1, "mtree build")
	})

	t.Run("TeardownStopsBeforeClaim", func(t *testing.T) {
		h := h.with(t)
		// A session of an mtree command that claims no table yet, as at
		// the very start of a command. It does not stop an update.
		pid := h.otherSession(h.env.N1Pool, mtreeAppName+"build - starting")
		busy := requireBusy(t, h.task("mtree_hold_a", "teardown").MtreeTeardown(), n1, "mtree build")
		assert.Equal(t, pid, busy.Holder.BackendPID)
		require.NoError(t, h.checked("mtree_hold_a", "update").UpdateMtree(true))
	})

	t.Run("CommandsStopDuringTeardown", func(t *testing.T) {
		h := h.with(t)
		// A teardown that runs on n1 and claims no table. A command that
		// comes after its look at the node stops too, also a first build.
		pid := h.otherSession(h.env.N1Pool, mtreeAppName+"teardown - other")
		busy := requireBusy(t, h.checked("mtree_hold_a", "update").UpdateMtree(true), n1, "mtree teardown")
		assert.Equal(t, pid, busy.Holder.BackendPID)
		name := pgx.Identifier{testSchema, "mtree_hold_late"}.Sanitize()
		for _, pool := range h.pools {
			execOK(t, h.ctx, pool, "CREATE TABLE IF NOT EXISTS "+name+" (id INT PRIMARY KEY, v TEXT)") // nosemgrep
		}
		defer func() {
			for _, pool := range h.pools {
				execOK(t, h.ctx, pool, "DROP TABLE IF EXISTS "+name) // nosemgrep
			}
		}()
		build := h.task("mtree_hold_late", "build")
		require.NoError(t, build.Validate())
		requireBusy(t, build.HoldTables(), n1, "mtree teardown")
	})

	t.Run("FirstBuildStopsAfterTeardownCheck", func(t *testing.T) {
		h := h.with(t)
		// A real teardown that passed its check of other commands and has
		// not removed anything yet. A first build that comes now stops, and
		// so does an update of a table with a tree.
		td := h.task("mtree_hold_a", "teardown")
		require.NoError(t, td.HoldTables())
		defer td.ReleaseTables()
		name := pgx.Identifier{testSchema, "mtree_hold_after"}.Sanitize()
		for _, pool := range h.pools {
			execOK(t, h.ctx, pool, "CREATE TABLE IF NOT EXISTS "+name+" (id INT PRIMARY KEY, v TEXT)") // nosemgrep
			execOK(t, h.ctx, pool, "INSERT INTO "+name+" VALUES (1, 'v')")                             // nosemgrep
		}
		defer func() {
			for _, pool := range h.pools {
				execOK(t, h.ctx, pool, "DROP TABLE IF EXISTS "+name) // nosemgrep
			}
		}()
		requireBusy(t, h.checked("mtree_hold_after", "build").BuildMtree(), n1, "mtree teardown")
		requireBusy(t, h.checked("mtree_hold_a", "update").UpdateMtree(true), n1, "mtree teardown")
	})

	t.Run("BusyOnOneNode", func(t *testing.T) {
		h := h.with(t)
		// Another process holds the table on n2 only.
		name := fmt.Sprintf("%supdate w%d other", mtreeAppName, h.oid(h.env.N2Pool, "mtree_hold_a"))
		pid := h.otherSession(h.env.N2Pool, name)
		busy := requireBusy(t, h.checked("mtree_hold_a", "update").UpdateMtree(true), n2, "mtree update")
		assert.Equal(t, pid, busy.Holder.BackendPID)
		// The claim taken on n1 ended with the command.
		require.Eventually(t, func() bool { return h.claims(h.env.N1Pool, "mtree_hold_a") == 0 },
			5*time.Second, 100*time.Millisecond)
	})

	t.Run("ReleasedAfterFailure", func(t *testing.T) {
		h := h.with(t)
		// A table without a tree: the update takes it and then fails.
		name := pgx.Identifier{testSchema, "mtree_hold_notree"}.Sanitize()
		for _, pool := range h.pools {
			execOK(t, h.ctx, pool, "CREATE TABLE IF NOT EXISTS "+name+" (id INT PRIMARY KEY, v TEXT)") // nosemgrep
			execOK(t, h.ctx, pool, "INSERT INTO "+name+" VALUES (1, 'v')")                             // nosemgrep
		}
		defer func() {
			for _, pool := range h.pools {
				execOK(t, h.ctx, pool, "DROP TABLE IF EXISTS "+name) // nosemgrep
			}
		}()
		err := h.checked("mtree_hold_notree", "update").UpdateMtree(true)
		require.ErrorIs(t, err, mtree.ErrMtreeNotFound)
		h.requireClaims("mtree_hold_notree", 0)
	})

	t.Run("TeardownForce", func(t *testing.T) {
		h := h.with(t)
		held := h.checked("mtree_hold_b", "update")
		require.NoError(t, held.HoldTables())
		t.Cleanup(held.ReleaseTables)
		td := h.task("mtree_hold_b", "teardown")
		td.Force = true
		require.NoError(t, td.MtreeTeardown())
		// The release works without the schema of ACE.
		held.ReleaseTables()
		h.requireClaims("mtree_hold_b", 0)
	})
}

// TestMtreeTableHoldEndsWithSession checks that the hold of a table ends
// with the session that shows it: when the server ends that session, as it
// does when the process of ACE dies, the next command takes the table.
func TestMtreeTableHoldEndsWithSession(t *testing.T) {
	h := newHoldEnv(t, "mtree_hold_dead")
	n1 := h.env.ServiceN1

	holder := h.checked("mtree_hold_dead", "update", n1)
	require.NoError(t, holder.HoldTables())
	// Once the release below runs in its goroutine, the cleanup must not
	// run a second release at the same time.
	releasing := false
	t.Cleanup(func() {
		if !releasing {
			holder.ReleaseTables()
		}
	})
	var stopped bool
	require.NoError(t, h.env.N1Pool.QueryRow(h.ctx, "SELECT pg_terminate_backend($1, 10000)",
		h.claimPID(h.env.N1Pool, "mtree_hold_dead")).Scan(&stopped))
	require.True(t, stopped)

	require.NoError(t, h.checked("mtree_hold_dead", "update", n1).UpdateMtree(true))

	// The release of a holder whose session ended does not fail and does
	// not hang.
	done := make(chan struct{})
	releasing = true
	go func() {
		holder.ReleaseTables()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Minute):
		t.Fatal("the release of a holder whose session ended hangs")
	}
}

// TestMtreeTeardownOnCheckedConnections checks that mtree teardown removes
// the schema of ACE through the connections of its check of other
// commands. The pool of the teardown has one connection on each node, the
// one that shows its claim, so teardown must do all its work on it. The
// cluster information also changes after the check and names a port of n1
// where no server listens; teardown must still remove the schema on the
// servers that it checked.
func TestMtreeTeardownOnCheckedConnections(t *testing.T) {
	h := newHoldEnv(t, "mtree_hold_moved")
	td := h.task("mtree_hold_moved", "teardown")
	td.MaxConnections = 1
	ctx, cancel := context.WithTimeout(h.ctx, 30*time.Second)
	defer cancel()
	td.Ctx = ctx
	require.NoError(t, td.HoldTables())
	defer td.ReleaseTables()

	data, err := os.ReadFile(td.ClusterName + ".json")
	require.NoError(t, err)
	var cluster types.ClusterConfig
	require.NoError(t, json.Unmarshal(data, &cluster))
	moved := false
	for i := range cluster.NodeGroups {
		if cluster.NodeGroups[i].Name == h.env.ServiceN1 {
			cluster.NodeGroups[i].Port = "1"
			moved = true
		}
	}
	require.True(t, moved)
	cluster.ClusterName = "mtree_hold_moved"
	data, err = json.Marshal(cluster)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(cluster.ClusterName+".json", data, 0o644))
	t.Cleanup(func() { _ = os.Remove(cluster.ClusterName + ".json") })
	td.ClusterName = cluster.ClusterName

	require.NoError(t, td.MtreeTeardown())
	for _, pool := range h.pools {
		assert.False(t, schemaExists(t, h.ctx, pool, config.Cfg.MTree.Schema))
	}
}

// writeHoldCluster writes the cluster file name with the nodes of h, and
// extra node groups after them, and returns the cluster name.
func (h *holdEnv) writeHoldCluster(t *testing.T, name string, extra ...types.NodeGroup) string {
	t.Helper()
	data, err := os.ReadFile(h.env.ClusterName + ".json")
	require.NoError(t, err)
	var cluster types.ClusterConfig
	require.NoError(t, json.Unmarshal(data, &cluster))
	var groups []types.NodeGroup
	for _, g := range cluster.NodeGroups {
		if g.Name == h.env.ServiceN1 || g.Name == h.env.ServiceN2 {
			groups = append(groups, g)
		}
	}
	require.Len(t, groups, 2)
	cluster.NodeGroups = append(groups, extra...)
	cluster.ClusterName = name
	data, err = json.Marshal(cluster)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(name+".json", data, 0o644))
	t.Cleanup(func() { _ = os.Remove(name + ".json") })
	return name
}

// TestMtreeTeardownStopsOnUncheckedNode checks that teardown, whose nodes
// were checked before it runs, as the HTTP API does, changes no node when
// the configuration got a node that the check did not see.
func TestMtreeTeardownStopsOnUncheckedNode(t *testing.T) {
	h := newHoldEnv(t, "mtree_hold_newnode")
	td := h.task("mtree_hold_newnode", "teardown")
	td.ClusterName = h.writeHoldCluster(t, "mtree_hold_newnode")
	td.Nodes = "all"
	require.NoError(t, td.HoldTables())
	defer td.ReleaseTables()

	data, err := os.ReadFile(td.ClusterName + ".json")
	require.NoError(t, err)
	var cluster types.ClusterConfig
	require.NoError(t, json.Unmarshal(data, &cluster))
	added := cluster.NodeGroups[1]
	added.Name = "mtree_hold_added"
	added.Port = "1"
	h.writeHoldCluster(t, td.ClusterName, added)

	err = td.MtreeTeardown()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no node was changed")
	for _, pool := range h.pools {
		assert.True(t, schemaExists(t, h.ctx, pool, config.Cfg.MTree.Schema))
	}
}

// TestMtreeTeardownTableOnHeldConnection checks that teardown-table does
// all its work on the connection that holds the table: with a pool of one
// connection, it still takes the table out of the publication.
func TestMtreeTeardownTableOnHeldConnection(t *testing.T) {
	h := newHoldEnv(t, "mtree_hold_tt_conn")
	inPublication := func(pool *pgxpool.Pool) bool {
		var in bool
		require.NoError(t, pool.QueryRow(h.ctx, `SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_publication_tables
			WHERE pubname = $1 AND schemaname = $2 AND tablename = $3)`,
			config.Cfg.MTree.CDC.PublicationName, testSchema, "mtree_hold_tt_conn").Scan(&in))
		return in
	}
	for _, pool := range h.pools {
		require.True(t, inPublication(pool))
	}

	tt := h.task("mtree_hold_tt_conn", "teardown-table")
	tt.MaxConnections = 1
	ctx, cancel := context.WithTimeout(h.ctx, 15*time.Second)
	defer cancel()
	tt.Ctx = ctx
	require.NoError(t, tt.MtreeTeardownTable())
	for _, pool := range h.pools {
		assert.False(t, inPublication(pool))
	}
}

// TestMtreeTableHoldListen checks that mtree teardown stops while mtree
// listen runs, that mtree update and mtree table-diff run next to listen,
// and that listen holds a table that CDC starts to track while listen runs,
// so that mtree teardown-table of that table stops.
func TestMtreeTableHoldListen(t *testing.T) {
	h := newHoldEnv(t, "mtree_hold_listen")
	n1 := h.env.ServiceN1

	listen := h.task("mtree_hold_listen", "listen")
	require.NoError(t, listen.Validate())
	require.NoError(t, listen.HoldTables())
	defer listen.ReleaseTables()
	ctx, cancel := context.WithCancel(h.ctx)
	watched := make(chan struct{})
	go func() {
		_ = listen.WatchHeldConnections(ctx)
		close(watched)
	}()
	defer func() {
		cancel()
		<-watched
	}()

	requireBusy(t, h.task("mtree_hold_listen", "teardown").MtreeTeardown(), n1, "mtree listen")

	// mtree update runs next to listen. It does not read the slot on the
	// nodes where listen holds the table: listen applies the changes.
	update := h.checked("mtree_hold_listen", "update")
	require.NoError(t, update.UpdateMtree(true))
	assert.ElementsMatch(t, []string{n1, h.env.ServiceN2}, update.CDCSkippedNodes)

	// mtree table-diff runs next to listen. It compares the trees that
	// listen keeps, and its result is incomplete.
	diff := h.checked("mtree_hold_listen", "diff")
	require.NoError(t, diff.DiffMtree())
	assert.ElementsMatch(t, []string{n1, h.env.ServiceN2}, diff.CDCSkippedNodes)
	assert.ElementsMatch(t, []string{n1, h.env.ServiceN2}, diff.DiffResult.Summary.CDCSkippedNodes)
	var withCode interface{ ExitCode() int }
	require.True(t, errors.As(diff.IncompleteError(), &withCode))
	assert.Equal(t, utils.ExitIncomplete, withCode.ExitCode())
	// A diff that skips CDC reads the slot on no node in any case: listen
	// does not make its result incomplete.
	skip := h.checked("mtree_hold_listen", "diff")
	skip.NoCDC = true
	require.NoError(t, skip.DiffMtree())
	assert.Empty(t, skip.CDCSkippedNodes)
	assert.NoError(t, skip.IncompleteError())
	// The diffs left no claim behind, and listen keeps its claim.
	h.requireClaims("mtree_hold_listen", 0)
	for _, pool := range h.pools {
		assert.Equal(t, 1, h.claims(pool, ""))
	}

	// A table built while listen runs is held by listen as soon as CDC
	// tracks it.
	name := pgx.Identifier{testSchema, "mtree_hold_listen_new"}.Sanitize()
	for _, pool := range h.pools {
		execOK(t, h.ctx, pool, "CREATE TABLE IF NOT EXISTS "+name+" (id INT PRIMARY KEY, v TEXT)")    // nosemgrep
		execOK(t, h.ctx, pool, "INSERT INTO "+name+" SELECT g, 'v'||g FROM generate_series(1, 50) g") // nosemgrep
	}
	t.Cleanup(func() {
		for _, pool := range h.pools {
			execOK(t, h.ctx, pool, "DROP TABLE IF EXISTS "+name) // nosemgrep
		}
	})
	require.NoError(t, h.checked("mtree_hold_listen_new", "build").BuildMtree())
	requireBusy(t, h.task("mtree_hold_listen_new", "teardown-table").MtreeTeardownTable(), n1, "mtree listen")
}

// TestMtreeTableHoldListenConnLost checks that mtree listen stops when the
// connection that shows its claim is lost: the claim ended with it, so
// listen no longer protects its tables.
func TestMtreeTableHoldListenConnLost(t *testing.T) {
	h := newHoldEnv(t, "mtree_hold_lost")

	listen := h.task("mtree_hold_lost", "listen")
	require.NoError(t, listen.Validate())
	require.NoError(t, listen.HoldTables())
	defer listen.ReleaseTables()
	watched := make(chan error, 1)
	done := make(chan struct{})
	ctx, cancel := context.WithCancel(h.ctx)
	go func() {
		watched <- listen.WatchHeldConnections(ctx)
		close(done)
	}()
	// The watcher uses the held connections: it must end before the
	// release above, also when a check stops the test.
	defer func() {
		cancel()
		<-done
	}()

	var stopped bool
	require.NoError(t, h.env.N1Pool.QueryRow(h.ctx, "SELECT pg_terminate_backend($1, 10000)",
		h.claimPID(h.env.N1Pool, "")).Scan(&stopped))
	require.True(t, stopped)

	select {
	case err := <-watched:
		require.Error(t, err)
		assert.Contains(t, err.Error(), "is lost")
	case <-time.After(40 * time.Second):
		t.Fatal("mtree listen does not notice that the connection that holds its tables is lost")
	}
}
