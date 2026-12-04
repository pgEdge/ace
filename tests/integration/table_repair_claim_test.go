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
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// holdRepairClaim shows the claim of table-repair on table in a session of
// pool, as another repair would, and returns the session and its PID. The
// claim reads the table if read is true and writes it otherwise. The session
// closes when the test ends.
func holdRepairClaim(t *testing.T, ctx context.Context, pool *pgxpool.Pool, table string, read bool) (*pgx.Conn, int) {
	t.Helper()
	pc, err := pool.Acquire(ctx)
	require.NoError(t, err)
	conn := pc.Hijack()
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	mode := "w"
	if read {
		mode = "r"
	}
	var oid uint32
	require.NoError(t, conn.QueryRow(ctx, "SELECT pg_catalog.to_regclass($1::text)::oid", table).Scan(&oid))
	_, err = conn.Exec(ctx, "SELECT pg_catalog.set_config('application_name', $1, false)",
		fmt.Sprintf("ace table-repair %s%d testholder", mode, oid))
	require.NoError(t, err)
	var pid int
	require.NoError(t, conn.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid))
	return conn, pid
}

// repairClaims returns the PIDs of the sessions that show a claim of
// table-repair on table on the node of pool.
func repairClaims(t *testing.T, ctx context.Context, pool *pgxpool.Pool, table string) []int {
	t.Helper()
	rows, err := pool.Query(ctx, `
		SELECT a.pid FROM pg_catalog.pg_stat_activity a
		WHERE a.application_name ~ ('^ace table-repair [rw]' || pg_catalog.to_regclass($1::text)::oid || ' ')
		ORDER BY a.pid`, table)
	require.NoError(t, err)
	pids, err := pgx.CollectRows(rows, pgx.RowTo[int])
	require.NoError(t, err)
	return pids
}

// tableRows returns all rows of table on the node of pool as text, in a
// fixed order, so that a test sees any change of the rows, not only of their
// number.
func tableRows(t *testing.T, ctx context.Context, pool *pgxpool.Pool, table string) []string {
	t.Helper()
	rows, err := pool.Query(ctx, fmt.Sprintf("SELECT r::text FROM %s r ORDER BY 1", table)) // nosemgrep
	require.NoError(t, err)
	lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	return lines
}

// requireTableBusy checks that err says that the table is busy on node, held
// by the session with PID pid of the command command.
func requireTableBusy(t *testing.T, err error, node string, pid int, command string) {
	t.Helper()
	require.ErrorIs(t, err, utils.ErrTableBusy)
	var busy *utils.TableBusyError
	require.True(t, errors.As(err, &busy), "error %v is not a TableBusyError", err)
	require.Equal(t, node, busy.Node)
	require.NotNil(t, busy.Holder)
	require.Equal(t, pid, busy.Holder.BackendPID)
	require.Equal(t, command, busy.Holder.Command)
	require.Nil(t, busy.Holder.Arguments, "the query text of a holder must not leave the node")
	var withCode interface{ ExitCode() int }
	require.True(t, errors.As(err, &withCode))
	require.Equal(t, utils.ExitTableBusy, withCode.ExitCode())
}

// TestTableRepairClaim checks that a repair takes the table on its nodes: a
// claim that writes where it changes rows, one that reads on a source of
// truth that it only reads, none in a dry run, and that it stops when another
// repair is in the way or when it loses a session.
func TestTableRepairClaim(t *testing.T) {
	env := newSpockEnv()
	ctx := context.Background()
	table := fmt.Sprintf("%s.%s", env.Schema, "customers")

	// prepare makes n1 and n2 differ and returns a diff of them. The test
	// leaves both nodes equal again.
	prepare := func(t *testing.T) string {
		env.setupDivergence(t, ctx, table)
		t.Cleanup(func() {
			env.repairTable(t, table, env.ServiceN1)
		})
		return env.runTableDiff(t, table, []string{env.ServiceN1, env.ServiceN2})
	}

	t.Run("busy_target", func(t *testing.T) {
		diffFile := prepare(t)
		_, pid := holdRepairClaim(t, ctx, env.N2Pool, table, false)

		task := env.newTableRepairTask(env.ServiceN1, table, diffFile)
		err := task.Run(false)
		requireTableBusy(t, err, env.ServiceN2, pid, "table-repair")
		// The claim on n1 is shown before n2 and cleared again.
		require.Empty(t, repairClaims(t, ctx, env.N1Pool, table))
		require.Equal(t, []int{pid}, repairClaims(t, ctx, env.N2Pool, table))
	})

	t.Run("shared_source_of_truth", func(t *testing.T) {
		diffFile := prepare(t)
		_, pid := holdRepairClaim(t, ctx, env.N1Pool, table, true)

		task := env.newTableRepairTask(env.ServiceN1, table, diffFile)
		require.NoError(t, task.Run(false))
		env.assertNoTableDiff(t, table)
		require.Equal(t, []int{pid}, repairClaims(t, ctx, env.N1Pool, table))
		require.Empty(t, repairClaims(t, ctx, env.N2Pool, table))
	})

	t.Run("target_is_source_of_another_repair", func(t *testing.T) {
		diffFile := prepare(t)
		_, pid := holdRepairClaim(t, ctx, env.N2Pool, table, true)

		task := env.newTableRepairTask(env.ServiceN1, table, diffFile)
		requireTableBusy(t, task.Run(false), env.ServiceN2, pid, "table-repair")
	})

	t.Run("bidirectional_is_exclusive", func(t *testing.T) {
		diffFile := prepare(t)
		_, pid := holdRepairClaim(t, ctx, env.N1Pool, table, true)

		task := env.newTableRepairTask("", table, diffFile)
		task.Bidirectional = true
		task.InsertOnly = true
		requireTableBusy(t, task.Run(false), env.ServiceN1, pid, "table-repair")
	})

	t.Run("dry_run_takes_no_claim", func(t *testing.T) {
		diffFile := prepare(t)
		_, pid := holdRepairClaim(t, ctx, env.N2Pool, table, false)

		task := env.newTableRepairTask(env.ServiceN1, table, diffFile)
		task.DryRun = true
		captureOutput(t, func() {
			require.NoError(t, task.Run(false))
		})
		require.Equal(t, []int{pid}, repairClaims(t, ctx, env.N2Pool, table))
	})

	t.Run("dry_run_with_plan_keeps_sessions", func(t *testing.T) {
		diffFile := prepare(t)
		// A dry run with a repair plan compares values on the nodes when
		// it runs, on the connections that it kept since its preparation.
		plan := `
version: 1
tables:
  ` + table + `:
    default_action: { type: keep_n1 }
    rules:
      - name: delete_extras_on_n2
        diff_type: [missing_on_n1]
        action: { type: delete }
      - name: insert_missing_on_n2
        diff_type: [missing_on_n2]
        action:
          type: apply_from
          from: n1
          mode: insert
      - name: prefer_changed_email_from_n2
        diff_type: [row_mismatch]
        columns_changed: [email]
        when: "NOT (n2.email = n1.email)"
        action: { type: keep_n2 }
`
		planPath := filepath.Join(t.TempDir(), "repair.yaml")
		require.NoError(t, os.WriteFile(planPath, []byte(plan), 0o644))
		// New sessions of the role of ACE end after one second without a
		// query. The repair must turn this off in each session that it
		// keeps, as soon as it opens it, also in a dry run.
		for _, pool := range []*pgxpool.Pool{env.N1Pool, env.N2Pool} {
			_, err := pool.Exec(ctx, "ALTER ROLE CURRENT_USER SET idle_session_timeout = '1s'")
			require.NoError(t, err)
			t.Cleanup(func() {
				_, err := pool.Exec(context.Background(), "ALTER ROLE CURRENT_USER RESET idle_session_timeout")
				assert.NoError(t, err)
			})
		}

		task := env.newTableRepairTask("", table, diffFile)
		task.RepairPlanPath = planPath
		task.DryRun = true
		t.Cleanup(task.Close)
		require.NoError(t, task.ValidateAndPrepare())
		// Longer than the timeout of the role: the server would end a
		// session of the repair that still had it.
		time.Sleep(2 * time.Second)
		captureOutput(t, func() {
			require.NoError(t, task.Run(true))
		})
	})

	t.Run("released_after_run", func(t *testing.T) {
		diffFile := prepare(t)

		task := env.newTableRepairTask(env.ServiceN1, table, diffFile)
		t.Cleanup(task.Close)
		require.NoError(t, task.ValidateAndPrepare())
		require.Len(t, repairClaims(t, ctx, env.N1Pool, table), 1)
		require.Len(t, repairClaims(t, ctx, env.N2Pool, table), 1)
		require.NoError(t, task.Run(true))
		require.Empty(t, repairClaims(t, ctx, env.N1Pool, table))
		require.Empty(t, repairClaims(t, ctx, env.N2Pool, table))
	})

	t.Run("lost_session", func(t *testing.T) {
		diffFile := prepare(t)
		before := tableRows(t, ctx, env.N2Pool, table)

		task := env.newTableRepairTask(env.ServiceN1, table, diffFile)
		t.Cleanup(task.Close)
		require.NoError(t, task.ValidateAndPrepare())
		holders := repairClaims(t, ctx, env.N2Pool, table)
		require.Len(t, holders, 1)
		_, err := env.N2Pool.Exec(ctx, "SELECT pg_terminate_backend($1)", holders[0])
		require.NoError(t, err)

		err = task.Run(true)
		require.ErrorContains(t, err, "on "+env.ServiceN2)
		require.Equal(t, before, tableRows(t, ctx, env.N2Pool, table), "the repair changed n2 without its claim")
		require.Empty(t, repairClaims(t, ctx, env.N1Pool, table))
	})

	t.Run("two_repairs_at_once", func(t *testing.T) {
		diffFile := prepare(t)

		first := env.newTableRepairTask(env.ServiceN1, table, diffFile)
		t.Cleanup(first.Close)
		require.NoError(t, first.ValidateAndPrepare())
		n1 := repairClaims(t, ctx, env.N1Pool, table)
		n2 := repairClaims(t, ctx, env.N2Pool, table)
		require.Len(t, n2, 1)

		second := env.newTableRepairTask(env.ServiceN1, table, diffFile)
		t.Cleanup(second.Close)
		requireTableBusy(t, second.Run(false), env.ServiceN2, n2[0], "table-repair")
		// The second repair holds nothing: its claim on n1 is cleared.
		require.Equal(t, n1, repairClaims(t, ctx, env.N1Pool, table))
		require.Equal(t, n2, repairClaims(t, ctx, env.N2Pool, table))

		require.NoError(t, first.Run(true))
		env.assertNoTableDiff(t, table)
	})

	t.Run("opposite_directions", func(t *testing.T) {
		diffFile := prepare(t)

		// One repair changes n2 from n1, the other n1 from n2.
		first := env.newTableRepairTask(env.ServiceN1, table, diffFile)
		t.Cleanup(first.Close)
		require.NoError(t, first.ValidateAndPrepare())
		n1 := repairClaims(t, ctx, env.N1Pool, table)
		require.Len(t, n1, 1)

		second := env.newTableRepairTask(env.ServiceN2, table, diffFile)
		t.Cleanup(second.Close)
		requireTableBusy(t, second.Run(false), env.ServiceN1, n1[0], "table-repair")
		require.Equal(t, n1, repairClaims(t, ctx, env.N1Pool, table))

		require.NoError(t, first.Run(true))
		env.assertNoTableDiff(t, table)
	})

	t.Run("next_to_mtree", func(t *testing.T) {
		mt := env.newMerkleTreeTask(t, table, []string{env.ServiceN1, env.ServiceN2})
		require.NoError(t, mt.RunChecks(false))
		require.NoError(t, mt.MtreeInit())
		t.Cleanup(func() { assert.NoError(t, mt.MtreeTeardown()) })
		require.NoError(t, mt.BuildMtree())
		diffFile := prepare(t)

		// mtree update runs while the repair holds the table.
		task := env.newTableRepairTask(env.ServiceN1, table, diffFile)
		t.Cleanup(task.Close)
		require.NoError(t, task.ValidateAndPrepare())
		require.NoError(t, mt.UpdateMtree(false))
		require.NoError(t, task.Run(true))

		// The change tracking of the tree got the changes of the repair.
		require.NoError(t, mt.UpdateMtree(false))
		require.NoError(t, mt.DiffMtree())
		require.Empty(t, diffPairs(t, mt))
	})

	t.Run("node_outside_the_repair", func(t *testing.T) {
		diffFile := prepare(t)

		task := env.newTableRepairTask(env.ServiceN1, table, diffFile)
		task.Nodes = env.ServiceN1
		err := task.Run(false)
		require.ErrorContains(t, err, fmt.Sprintf("node %s of the diff is not a node of this repair", env.ServiceN2))
		require.Empty(t, repairClaims(t, ctx, env.N1Pool, table))
	})
}
