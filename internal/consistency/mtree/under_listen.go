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

package mtree

import (
	"context"
	"fmt"
	"os"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/db/queries"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/types"
	"github.com/vbauerster/mpb/v8"
	"github.com/vbauerster/mpb/v8/decor"
)

// A node where mtree listen holds the table has two writers of the tree:
// mtree listen marks leaves dirty and adds to their counters in its apply
// transactions, and mtree table-diff hashes the dirty leaves again. There
// the diff hashes each leaf in its own short transaction that holds the row
// lock of this leaf and nothing else, so it cannot be a part of a deadlock
// with an apply transaction, whatever the order of the locks of the apply.
// The hash is read after the lock: a change that the apply makes after the
// lock marks the leaf dirty again after the commit, and a change made
// before the lock is in the hash. The diff does not split or merge leaves
// there and does not change the counters: they decide the split, which
// only mtree update makes. A leaf with enough inserts for a split stays
// dirty, so that mtree update checks it.

// checkUnderListen returns an error with exit code utils.ExitIncomplete if
// all leaf hashes of the tree on node name are stale, because the non-key
// columns changed, the table was rewritten or the basis encoding of the
// hashes changed. mtree listen holds the table on the node, and the diff
// does not hash the whole tree again next to it. It does not compare
// either: if the change came to every node, the stale hashes can match and
// hide differences.
func (m *MerkleTreeTask) checkUnderListen(db queries.DBQuerier, name string, columnsChanged bool) error {
	encoding, err := queries.GetHashEncoding(m.Ctx, db, m.Schema, m.Table)
	if err != nil {
		return fmt.Errorf("error getting hash encoding on node %s: %w", name, err)
	}
	var change string
	switch {
	case columnsChanged:
		change = "the columns of the table changed or the table was rewritten"
	case encoding != m.hashBasis:
		change = fmt.Sprintf("the basis encoding of the hashes changed (%q -> %q)", encoding, m.hashBasis)
	default:
		return nil
	}
	return &utils.ExitCodeError{
		Code: utils.ExitIncomplete,
		Err: fmt.Errorf("node %s: %s, so every leaf hash of the Merkle tree of %s.%s is stale; "+
			"mtree listen holds the table on this node, so mtree table-diff does not hash the whole tree again and does not compare; "+
			"run 'mtree update' at a time when mtree listen does not hold the table",
			name, change, m.Schema, m.Table),
	}
}

// updateUnderListen hashes again the dirty leaves of the tree on node name,
// where mtree listen holds the table. Each leaf is hashed in its own
// transaction, and then the parents are built again in one more
// transaction.
func (m *MerkleTreeTask) updateUnderListen(pool *pgxpool.Pool, name string) error {
	blocks, err := queries.GetDirtyAndNewBlocks(m.Ctx, pool, m.mtreeTable(), m.SimplePrimaryKey, m.Key)
	if err != nil {
		return fmt.Errorf("error getting dirty blocks on node %s: %w", name, err)
	}
	if len(blocks) == 0 {
		fmt.Printf("No updates needed for %s\n", name)
		return nil
	}
	fmt.Printf("Found %d blocks to update; mtree listen holds the table on %s, so each block is hashed in its own transaction\n",
		len(blocks), name)
	if err := m.rehashLeavesOneByOne(pool, name, blocks, "Recomputing leaf hashes:"); err != nil {
		return fmt.Errorf("failed to recompute leaf hashes on node %s: %w", name, err)
	}
	fmt.Println("Rebuilding parent nodes")
	if err := m.rebuildParents(pool); err != nil {
		return fmt.Errorf("failed to rebuild parent nodes on node %s: %w", name, err)
	}
	fmt.Printf("Successfully updated %d blocks on %s\n", len(blocks), name)
	return nil
}

// refreshStaleLeavesUnderListen hashes again the leaves at positions on
// node name, where mtree listen holds the table: each leaf in its own
// transaction, and then the parents in one more transaction.
func (m *MerkleTreeTask) refreshStaleLeavesUnderListen(pool *pgxpool.Pool, name string, positions []int64) error {
	blocks, err := queries.GetLeavesByPositions(m.Ctx, pool, m.mtreeTable(), positions, m.SimplePrimaryKey, m.Key)
	if err != nil {
		return err
	}
	if len(blocks) == 0 {
		return nil
	}
	if err := m.rehashLeavesOneByOne(pool, name, blocks, "Refreshing stale blocks:"); err != nil {
		return err
	}
	return m.rebuildParents(pool)
}

// rehashLeavesOneByOne hashes every leaf of blocks on node name in its own
// transaction, with several workers. The first error stops all workers.
func (m *MerkleTreeTask) rehashLeavesOneByOne(pool *pgxpool.Pool, name string, blocks []types.BlockRange, barMessage string) error {
	baseCtx := m.Ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	ctx, cancel := context.WithCancel(baseCtx)
	defer cancel()

	numWorkers := min(m.workerCount(barMessage), len(blocks))
	p := mpb.New(mpb.WithOutput(os.Stderr))
	bar := p.AddBar(int64(len(blocks)),
		mpb.BarRemoveOnComplete(),
		mpb.PrependDecorators(
			decor.Name(barMessage, decor.WC{W: 25}),
			decor.CountersNoUnit("%d / %d", decor.WCSyncWidth),
		),
		mpb.AppendDecorators(
			decor.Elapsed(decor.ET_STYLE_GO),
		),
	)

	var (
		wg       sync.WaitGroup
		once     sync.Once
		firstErr error
	)
	work := make(chan types.BlockRange)
	for range numWorkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for b := range work {
				if err := m.rehashLeafLocked(ctx, pool, name, b); err != nil {
					once.Do(func() {
						firstErr = err
						cancel()
					})
					return
				}
				bar.Increment()
			}
		}()
	}
feed:
	for _, b := range blocks {
		select {
		case work <- b:
		case <-ctx.Done():
			break feed
		}
	}
	close(work)
	wg.Wait()
	bar.SetTotal(-1, true)
	p.Wait()
	if firstErr != nil {
		return firstErr
	}
	return baseCtx.Err()
}

// rehashLeafLocked hashes the leaf b on node name in its own transaction.
// It locks the row of the leaf first and reads the rows of the leaf in the
// next statement, which in READ COMMITTED takes a new snapshot after the
// lock. A lost commit leaves the leaf dirty, and it is hashed again later,
// so the commit does not wait for the flush of the WAL.
func (m *MerkleTreeTask) rehashLeafLocked(ctx context.Context, pool *pgxpool.Pool, name string, b types.BlockRange) error {
	mtreeTable := m.mtreeTable()
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return fmt.Errorf("failed to begin a transaction on node %s: %w", name, err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // after a commit the rollback does nothing
	if _, err := tx.Exec(ctx, "SET LOCAL synchronous_commit = off"); err != nil {
		return fmt.Errorf("failed to set synchronous_commit on node %s: %w", name, err)
	}
	found, err := queries.LockLeaf(ctx, tx, mtreeTable, b.NodePosition)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("leaf %d of %s is missing on node %s", b.NodePosition, mtreeTable, name)
	}
	h, err := queries.ComputeLeafHashes(ctx, tx, m.Schema, m.Table, m.Key, m.nodeCastTypes(name), b.RangeStart, b.RangeEnd, m.Cols, m.hashForms[name])
	if err != nil {
		return fmt.Errorf("failed to compute leaf hash for block %q-%q on node %s: %w", b.RangeStart, b.RangeEnd, name, err)
	}
	if err := queries.SetLeafHashClean(ctx, tx, mtreeTable, b.NodePosition, h, m.splitThreshold()); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit the hash of leaf %d on node %s: %w", b.NodePosition, name, err)
	}
	return nil
}

// rebuildParents builds the parent nodes of the tree again in one
// transaction on a connection of pool.
func (m *MerkleTreeTask) rebuildParents(pool *pgxpool.Pool) error {
	tx, err := pool.Begin(m.Ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(m.Ctx) //nolint:errcheck // after a commit the rollback does nothing
	if err := m.buildParentNodes(tx); err != nil {
		return err
	}
	return tx.Commit(m.Ctx)
}

// splitThreshold returns the number of inserts after which a leaf is
// checked for a split.
func (m *MerkleTreeTask) splitThreshold() int {
	return m.BlockSize / 2
}

// mtreeTable returns the quoted name of the tree table of the task.
func (m *MerkleTreeTask) mtreeTable() string {
	return pgx.Identifier{m.aceSchema(), fmt.Sprintf("ace_mtree_%s_%s", m.Schema, m.Table)}.Sanitize()
}
