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
func rehashBlock(ctx context.Context, pool *pgxpool.Pool, info *tableInfo, node string, start []string) (bool, error) {
	hashed := false
	err := pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		b, ok, err := lockDirtyBlock(ctx, tx, info, start)
		if err != nil || !ok {
			return err
		}
		if err := checkBuiltFor(ctx, tx, info, node); err != nil {
			return err
		}
		h, err := queries.ComputeLeafHashes(ctx, tx, info.schema, info.table, info.key,
			info.castTypes[node], b.start, b.end, info.cols, info.forms[node])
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
		return false, fmt.Errorf("failed to hash %s of %s.%s again: %w", describeBlock(start), info.schema, info.table, err)
	}
	return hashed, nil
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
// held.
func rehashDirty(ctx context.Context, pool *pgxpool.Pool, info *tableInfo, node string, pos blockPos, limit int) (blockPos, int, int, error) {
	starts, err := dirtyBlocks(ctx, pool, info, pos, limit)
	if err != nil {
		return pos, 0, 0, fmt.Errorf("failed to read the dirty blocks of %s.%s: %w", info.schema, info.table, err)
	}
	skipped := 0
	for _, start := range starts {
		hashed, err := rehashBlock(ctx, pool, info, node, start)
		if err != nil {
			return pos, 0, 0, err
		}
		if !hashed {
			skipped++
		}
		pos = blockPos{set: true, start: start}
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
}

// newRehasher returns the rehasher of node n.
func newRehasher(n *node, limit int, period time.Duration) *rehasher {
	return &rehasher{n: n, names: n.tableNames(), limit: limit, period: period}
}

// run makes a step every period until ctx ends or a step fails.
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
		if err := r.step(ctx); err != nil && ctx.Err() == nil {
			return err
		}
	}
}

// step hashes again up to limit dirty blocks, from the place where the
// last step stopped. It goes to the next table when a table has no more
// dirty blocks after its place, and looks at each table at most once.
func (r *rehasher) step(ctx context.Context) error {
	left := r.limit
	for seen := 0; seen < len(r.names) && left > 0; seen++ {
		q := r.names[r.tbl]
		pos, looked, skipped, err := rehashDirty(ctx, r.n.pool, r.n.tables[q], r.n.name, r.pos, left)
		if err != nil {
			return err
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
	return nil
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
