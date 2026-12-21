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

package blockmap

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/pkg/logger"
)

// The structure of a block list is its starts. A change of the structure on
// one node runs in one transaction of that node: it locks the metadata row
// of the table, checks the generation, removes and adds starts, makes the
// blocks that change their range dirty without a hash, and writes the new
// generation. A block that changes its range gets no hash from elsewhere:
// the node hashes its own rows again, so a change of the structure cannot
// hide a difference in the data. Only a command that shows s on every node
// of the cluster changes the structure, so no build and no other change of
// the structure runs at the same time.

// structureLockTimeout bounds each wait for a lock of a change of the
// structure, so that a change does not hold the locks of one node while it
// waits on another, and does not wait long behind a rehash or a diff.
const structureLockTimeout = "50ms"

// setStructureLockTimeout sets the lock timeout of a change of the
// structure for the rest of the transaction tx.
func setStructureLockTimeout(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, "SELECT pg_catalog.set_config('lock_timeout', $1, true)", structureLockTimeout)
	return err
}

// errLockBusy means that a change of the structure could not get a lock in
// its lock timeout.
var errLockBusy = errors.New("a lock of the block list is busy")

// errNotOneGeneration means that the block lists of the table do not have
// the generation that a change of the structure expects.
var errNotOneGeneration = errors.New("the block lists do not have one generation on all nodes")

// structureChange is a change of the structure of the block list of one
// table on one node.
type structureChange struct {
	// expect is the generation that the block list must have.
	expect time.Time
	// remove are the starts to remove. The rows of such a block go to the
	// block before it, which must be in clear. The open start cannot be
	// removed.
	remove [][]string
	// add are the starts to add, as dirty blocks without a hash.
	add [][]string
	// clear are the starts of the blocks that keep their start but change
	// their range. They become dirty without a hash.
	clear [][]string
	// gen is the generation to write, and prev the generation to keep as
	// the previous one, or nil.
	gen  time.Time
	prev *time.Time
}

// applyStructure applies ch to the block list of the table of info on node
// n in tx. It returns errNotOneGeneration if the block list does not have
// the generation ch.expect, and an error that wraps errLockBusy if a lock
// was not free in a lock timeout that the caller set. It returns an error
// if a start to remove or to clear is not in the block list, so that a
// change made from a stale list does not commit.
func applyStructure(ctx context.Context, tx pgx.Tx, n *node, info *tableInfo, ch structureChange) error {
	var cur time.Time
	err := tx.QueryRow(ctx, lockMetadataSQL(), info.schema, info.table).Scan(&cur)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("node %s: the table has no block list", n.name)
	}
	if err != nil {
		return structureStepError(n, "lock the metadata", err)
	}
	if !cur.Equal(ch.expect) {
		return fmt.Errorf("node %s: %w", n.name, errNotOneGeneration)
	}
	for _, s := range ch.remove {
		if s == nil {
			return fmt.Errorf("node %s: the block with the open start cannot be removed", n.name)
		}
		sql, args := deleteBlockSQL(info, s)
		if err := execOneBlock(ctx, tx, n, "remove a block", sql, args); err != nil {
			return err
		}
	}
	if len(ch.add) > 0 {
		if _, err := tx.Exec(ctx, insertStartsSQL(info), startColumns(ch.add, len(info.key))...); err != nil {
			return structureStepError(n, "add the new blocks", err)
		}
	}
	for _, s := range ch.clear {
		sql, args := clearBlockSQL(info, s)
		if err := execOneBlock(ctx, tx, n, "mark a block dirty", sql, args); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(ctx, setGenerationSQL(), info.schema, info.table, ch.gen, ch.prev); err != nil {
		return structureStepError(n, "store the generation", err)
	}
	return nil
}

// execOneBlock runs the statement sql of the step what in tx and returns an
// error unless it changed exactly one block.
func execOneBlock(ctx context.Context, tx pgx.Tx, n *node, what, sql string, args []any) error {
	tag, err := tx.Exec(ctx, sql, args...)
	if err != nil {
		return structureStepError(n, what, err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("node %s: failed to %s: the block is not in the block list", n.name, what)
	}
	return nil
}

// structureStepError returns the error of the step what of a change of the
// structure on node n: it wraps errLockBusy for a lock that was not free in
// the lock timeout, so that the caller can try again.
func structureStepError(n *node, what string, err error) error {
	var pgErr *pgconn.PgError
	// 55P03 is lock_not_available, the error of lock_timeout.
	if errors.As(err, &pgErr) && pgErr.Code == "55P03" {
		return fmt.Errorf("node %s: failed to %s: %w", n.name, what, errLockBusy)
	}
	return fmt.Errorf("node %s: failed to %s: %w", n.name, what, err)
}

// startColumns returns the starts as one text array per key column of n
// columns, the parameters of the statement that adds new starts.
func startColumns(starts [][]string, n int) []any {
	cols := make([]any, n)
	for k := 0; k < n; k++ {
		col := make([]string, len(starts))
		for i, s := range starts {
			col[i] = s[k]
		}
		cols[k] = col
	}
	return cols
}

// readStarts reads the starts of the blocks of the table of info with db,
// in key order.
func readStarts(ctx context.Context, db queries.DBQuerier, info *tableInfo) ([][]string, error) {
	rows, err := db.Query(ctx, blockListSQL(info), info.schema, info.table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var starts [][]string
	for rows.Next() {
		vals, dest := scanStart(len(info.key))
		var gen *time.Time
		var h []byte
		var dirty bool
		if err := rows.Scan(append(append([]any{&gen}, dest...), &h, &dirty)...); err != nil {
			return nil, err
		}
		starts = append(starts, boundOf(vals))
	}
	return starts, rows.Err()
}

// mayChangeStructure returns true when the command may change the structure
// of the block lists of nodes. A command changes the structure only when it
// works on every node of the cluster and shows s on all of them: then no
// build stores a block list and no other command changes the structure
// while it runs.
func (t *Task) mayChangeStructure(nodes []*node) bool {
	if !t.everyNode {
		logger.Info("blockmap %s works on some of the nodes; it does not change the structure of the block lists", t.command)
		return false
	}
	for _, n := range nodes {
		if !n.claim.has(letterStream) {
			logger.Info("blockmap %s does not read the slot of node %s; it does not change the structure of the block lists",
				t.command, n.name)
			return false
		}
	}
	return true
}

// structureLoop finishes the splits that changed some of the nodes only
// every period, and splits the blocks of the candidates of the queue
// whenever the queue gets one, until ctx ends. A node that was not
// available when a split stopped gets the rest of the split once it
// answers again.
func (t *Task) structureLoop(ctx context.Context, nodes []*node, queue *splitQueue, period time.Duration) {
	tick := time.NewTicker(period)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			t.finishSplits(ctx, nodes)
		case <-queue.wake:
			t.drainSplits(ctx, nodes, queue)
		}
	}
}
