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
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/pkg/logger"
)

// blockRange is a block with its bounds; a nil bound is open.
type blockRange struct {
	start, end []string
}

// blockPos is a place in a block list, in key order: before every block
// when set is false, and otherwise right after the block that starts at
// start. A nil start is the open start of the first block.
type blockPos struct {
	set   bool
	start []string
}

// describeBlock returns a name of the block that starts at start for
// messages.
func describeBlock(start []string) string {
	if start == nil {
		return "the first block"
	}
	return "the block that starts at (" + strings.Join(start, ", ") + ")"
}

// rehashBlock hashes the block of the table that starts at start again in
// its own transaction, if the block is dirty and no other session hashes it
// now, and reports whether it did. The transaction locks the row of the
// block, so a mark of the block waits for it, and reads the end of the
// block, the start of the next block. A mark that comes after the commit
// makes the block dirty again.
//
// The transaction also checks that the block list was built for the
// definition of the table in info. A build that replaces the block table
// waits for the lock of the transaction; if the build came first, the check
// reads its new metadata row. So a process that read the table before a
// build for a new definition stores no hash of the old columns.
//
// Logical decoding can give a transaction a short time before new snapshots
// see it: the commit record is written before the transaction leaves
// ProcArray, and with a synchronous standby the transaction can wait there
// long. If a block is hashed again in this window, its hash misses the
// change and its flag is cleared, and the change does not mark it again.
// The hash stays wrong until the next change of the block or the next
// build, so a comparison can report a difference that does not exist or
// miss one that exists. The window is accepted: blockmap finds differences.
// A new build removes the wrong hashes made so far, but a later change can
// fall in the window again.
//
// A split of the block can commit after the snapshot of the query and
// before its lock. Then the hash covers the old, wider range of the block.
// Such a hash cannot hide a difference: it covers all rows of the block,
// and if the extra range has rows, it differs from the hashes of the other
// nodes. The comparison that finds the difference makes the block dirty
// again.
//
// It also returns the number of rows of the block when the block list has a
// target block size, and 0 otherwise.
func rehashBlock(ctx context.Context, pool *pgxpool.Pool, info *tableInfo, node string, start []string) (bool, int64, error) {
	hashed := false
	var rows int64
	err := pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		b, ok, err := lockDirtyBlock(ctx, tx, info, start)
		if err != nil || !ok {
			return err
		}
		if err := checkBuiltFor(ctx, tx, info, node); err != nil {
			return err
		}
		var h []byte
		if info.blockSize > 0 {
			h, rows, err = queries.ComputeLeafHashAndCount(ctx, tx, info.schema, info.table, info.key,
				info.castTypes[node], b.start, b.end, info.cols, info.forms[node])
		} else {
			h, err = queries.ComputeLeafHashes(ctx, tx, info.schema, info.table, info.key,
				info.castTypes[node], b.start, b.end, info.cols, info.forms[node])
		}
		if err != nil {
			return err
		}
		sql, args := storeHashSQL(info, start)
		if _, err := tx.Exec(ctx, sql, append([]any{h}, args...)...); err != nil {
			return err
		}
		hashed = true
		return nil
	})
	if err != nil {
		return false, 0, fmt.Errorf("failed to hash %s of %s.%s again: %w", describeBlock(start), info.schema, info.table, err)
	}
	return hashed, rows, nil
}

// lockDirtyBlock locks the block of the table that starts at start in tx
// and returns its bounds: the end of the block is the start of the next
// block. ok is false when the block is not dirty, or when another session
// holds its row.
func lockDirtyBlock(ctx context.Context, tx pgx.Tx, info *tableInfo, start []string) (blockRange, bool, error) {
	vals, dest := scanStart(len(info.key))
	sql, args := lockDirtyBlockSQL(info, start)
	err := tx.QueryRow(ctx, sql, args...).Scan(dest...)
	if errors.Is(err, pgx.ErrNoRows) {
		return blockRange{}, false, nil
	}
	if err != nil {
		return blockRange{}, false, err
	}
	return blockRange{start: start, end: boundOf(vals)}, true, nil
}

// scanStart returns n text values of a start and the destinations to scan
// them into.
func scanStart(n int) ([]*string, []any) {
	vals := make([]*string, n)
	dest := make([]any, n)
	for i := range vals {
		dest[i] = &vals[i]
	}
	return vals, dest
}

// checkBuiltFor returns ErrListsChanged if the block list of the table on
// node was not built for the definition of the table in info, or with the
// hash version and the encoding of info: a build stored a new block list
// after info was read, and hashes of the columns of info would be wrong in
// it.
func checkBuiltFor(ctx context.Context, tx pgx.Tx, info *tableInfo, node string) error {
	s, err := readListState(ctx, tx, node, info.schema, info.table)
	if err != nil {
		return err
	}
	if checkHashVersion(node, info, s) != nil || s.basis != info.basis {
		return fmt.Errorf("%w: blockmap build stored a new block list of %s.%s on node %s after this process read the table; start it again",
			ErrListsChanged, info.schema, info.table, node)
	}
	return nil
}

// dirtyBlocks returns the starts of the dirty blocks of the table after
// pos, at most limit of them, in key order. A limit of zero or less means
// all.
func dirtyBlocks(ctx context.Context, db queries.DBQuerier, info *tableInfo, pos blockPos, limit int) ([][]string, error) {
	var lim any
	if limit > 0 {
		lim = limit
	}
	sql, args := dirtyBlocksSQL(info, pos, lim)
	rows, err := db.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var starts [][]string
	for rows.Next() {
		vals, dest := scanStart(len(info.key))
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		starts = append(starts, boundOf(vals))
	}
	return starts, rows.Err()
}

// rehashDirty hashes again the dirty blocks of the table after pos, at
// most limit of them, or all of them for a limit of zero or less. It
// returns the place after the last block that it looked at, the number of
// blocks that it looked at, and the number of them that another session
// held or that wait for a split. On an error of a block, the number of
// blocks that it looked at counts the failed block too. With a queue, it
// adds to the queue each block that it finds with more than twice the
// target block size of rows, as a candidate found on node, and it skips
// the blocks that the queue has: they are about to change.
func rehashDirty(ctx context.Context, pool *pgxpool.Pool, info *tableInfo, node string, pos blockPos, limit int,
	queue *splitQueue) (blockPos, int, int, error) {
	starts, err := dirtyBlocks(ctx, pool, info, pos, limit)
	if err != nil {
		return pos, 0, 0, fmt.Errorf("failed to read the dirty blocks of %s.%s: %w", info.schema, info.table, err)
	}
	q := info.schema + "." + info.table
	skipped := 0
	for i, start := range starts {
		pos = blockPos{set: true, start: start}
		if queue != nil && queue.has(q, start) {
			skipped++
			continue
		}
		hashed, rows, err := rehashBlock(ctx, pool, info, node, start)
		if err != nil {
			return pos, i + 1, skipped, err
		}
		if !hashed {
			skipped++
		}
		if queue != nil && grown(rows, info.blockSize) {
			queue.add(splitCandidate{node: node, q: q, start: start})
		}
	}
	return pos, len(starts), skipped, nil
}

// rehasher hashes the dirty blocks of the tables of one node again, a
// limited number at a time, in key order and table by table, around and
// around. It keeps its place between the steps.
type rehasher struct {
	n      *node
	names  []string
	tbl    int
	pos    blockPos
	limit  int
	period time.Duration
	// queue gets the candidates for a split, or is nil when the command
	// does not split blocks.
	queue *splitQueue
	// dirty hashes again at most limit dirty blocks of a table after pos.
	// It returns the place after the last block that it looked at, the
	// number of blocks that it looked at, also on an error, and the number
	// of them that it did not hash.
	dirty func(ctx context.Context, info *tableInfo, pos blockPos, limit int) (blockPos, int, int, error)
}

// newRehasher returns the rehasher of node n. queue gets the candidates for
// a split, or is nil.
func newRehasher(n *node, limit int, period time.Duration, queue *splitQueue) *rehasher {
	r := &rehasher{n: n, names: n.tableNames(), limit: limit, period: period, queue: queue}
	r.dirty = func(ctx context.Context, info *tableInfo, pos blockPos, limit int) (blockPos, int, int, error) {
		return rehashDirty(ctx, n.pool, info, n.name, pos, limit, queue)
	}
	return r
}

// run makes a step every period until ctx ends. An error of a step does
// not end it: a hash that was not made again costs only a block that stays
// dirty, and the comparison takes the rows of such a block.
func (r *rehasher) run(ctx context.Context) error {
	if len(r.names) == 0 {
		return nil
	}
	tick := time.NewTicker(r.period)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
		r.step(ctx)
	}
}

// step hashes again up to limit dirty blocks, from the place where the
// last step stopped. It goes to the next table when a table has no more
// dirty blocks after its place, and looks at each table at most once. An
// error goes to the log, so that one block or one table does not stop the
// work on the others. When a block fails, the step goes on after that block
// in the same table, and the block stays dirty until the next round. When
// the dirty blocks of a table cannot be read, the step goes to the next
// table. The blocks that it looked at before an error count against the
// limit.
func (r *rehasher) step(ctx context.Context) {
	left := r.limit
	for seen := 0; seen < len(r.names) && left > 0; seen++ {
		q := r.names[r.tbl]
		pos, looked, skipped, err := r.dirty(ctx, r.n.tables[q], r.pos, left)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			left -= looked
			if looked > 0 {
				logger.Warn("node %s: %v; going on after this block", r.n.name, err)
				r.pos = pos
				seen--
				continue
			}
			logger.Warn("node %s: %v; going on with the next table", r.n.name, err)
			r.tbl = (r.tbl + 1) % len(r.names)
			r.pos = blockPos{}
			continue
		}
		if looked > 0 {
			logger.Debug("Hashed %d dirty blocks of %s on node %s again; %d were busy", looked-skipped, q, r.n.name, skipped)
		}
		left -= looked
		r.pos = pos
		if left > 0 {
			r.tbl = (r.tbl + 1) % len(r.names)
			r.pos = blockPos{}
		}
	}
}

// boundOf returns the key of a block bound, or nil for an open bound.
func boundOf(vals []*string) []string {
	out := make([]string, len(vals))
	for i, v := range vals {
		if v == nil {
			return nil
		}
		out[i] = *v
	}
	return out
}
