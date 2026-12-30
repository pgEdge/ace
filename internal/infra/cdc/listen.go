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

package cdc

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/internal/infra/db"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/logger"
	"github.com/pgedge/ace/pkg/types"
)

// ErrSlotBusy signals that a bounded CDC drain could not run because the
// node's logical replication slot is already held by another active consumer
// (typically a running `mtree listen`). Bounded callers (UpdateMtree) treat
// this as a per-node skip rather than a fatal error; the continuous listener
// never returns it as terminal.
var ErrSlotBusy = errors.New("replication slot is held by another consumer")

// isSlotBusyErr reports whether err wraps a PostgreSQL "object in use" error
// (SQLSTATE 55006), which is what StartReplication returns when the slot is
// already active for another PID.
func isSlotBusyErr(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "55006"
}

// Since we're using the native pgoutput plugin, there are some wire protocol
// specifics that need to be used for parsing the messages. pglogrepl helps
// abstract away a lot of the low-level details, but wherever raw codes, flags, OIDs,
// etc. are used, we have provided the necessary context when needed.

// cdcMsg is one decoded CDC change (INSERT/UPDATE/DELETE) buffered during a
// drain, carrying only what a Merkle-tree update needs to locate the change.
type cdcMsg struct {
	operation string
	schema    string
	table     string
	// pkey is the primary key of the table at the time of the change.
	pkey *tableKey
	// key holds the text of each primary key column of the changed row, as
	// pgoutput sends it, in the order of the primary key. The Merkle tree
	// update only needs the key (to mark the containing leaf block dirty and
	// bump its counters); the rest of the row is recomputed from the live
	// table at hash time. Keeping only the key -- rather than the whole tuple
	// -- bounds per-change memory to the key, not the row.
	key []string
}

// tableKey is the primary key of a published table and the way to take it
// from a change.
type tableKey struct {
	// pos is the position of each primary key column, in the order of the
	// primary key, among the columns of the relation message.
	pos []int
	// castTypes is the cast type of each primary key column, in the order of
	// the primary key.
	castTypes []string
}

// ListenForChanges runs a continuous (unbounded) CDC drain for a node, applying
// changes to its Merkle tree until ctx is cancelled. It is the long-running
// counterpart to UpdateFromCDC. It returns the error that stops the drain of
// the node. A cancel of ctx is the normal stop and gives no error.
func ListenForChanges(ctx context.Context, nodeInfo types.Node) error {
	if err := processReplicationStream(ctx, nodeInfo, true); err != nil && ctx.Err() == nil {
		return err
	}
	return nil
}

// UpdateFromCDC runs one bounded CDC drain for a node: it catches the node's
// Merkle tree up to a WAL position that covers every commit visible at call
// time (see getDrainTargetLSN), then returns. It returns an error rather than
// reporting success if it cannot reach that snapshot, so a stale tree is never
// silently treated as current (ACE-190).
func UpdateFromCDC(ctx context.Context, nodeInfo types.Node) error {
	return processReplicationStream(ctx, nodeInfo, false)
}

// FlushBatchSize is the largest number of changes that the stream passes to
// the applier in one batch. A transaction with more changes is applied in
// several batches before its commit message comes, so memory stays bounded
// however large the transaction is (proto_version '1' sends a transaction
// only after its commit). Only primary keys are buffered, so per-change
// memory scales with the key size, not the row width; this knob mainly
// trades apply round-trips against per-apply array size. The
// cdc_flush_batch_size config key overrides this default. It is a package
// var so tests can adjust it.
var FlushBatchSize = 10_000

// ApplyBatchWindow is the longest time that the stream collects complete
// transactions into one batch before it passes the batch to the applier.
// The applier applies a batch in one tree transaction, so a longer window
// gives fewer tree transactions under load and a later tree update at low
// load. The cdc_apply_batch_ms config key overrides this default.
var ApplyBatchWindow = 100 * time.Millisecond

// processReplicationStream drains a node's logical-replication slot and applies
// the decoded changes to its Merkle tree. With continuous=true it streams
// until ctx is cancelled. With continuous=false it performs a bounded
// catch-up: it must reach the call-time snapshot (drainTargetLSN) and apply
// everything up to it before reporting success. In both modes one goroutine
// reads the stream and one applier applies the changes in stream order.
func processReplicationStream(ctx context.Context, nodeInfo types.Node, continuous bool) error {
	pool, err := auth.GetClusterNodeConnection(ctx, nodeInfo, auth.ConnectionOptions{})
	if err != nil {
		logger.Error("failed to get connection pool: %v", err)
		return fmt.Errorf("failed to get connection pool: %w", err)
	}
	defer pool.Close()
	processingCtx := context.WithoutCancel(ctx)

	mtreeCfg := config.Get().MTree
	cfg := mtreeCfg.CDC
	mtreeSchema := mtreeCfg.Schema
	publication := cfg.PublicationName
	slotName := cfg.SlotName
	var startLSNStr string
	var pubCommitLSNStr string
	var tables []string
	func() {
		tx, err := pool.Begin(ctx)
		if err != nil {
			logger.Error("failed to begin transaction: %v", err)
			return
		}
		defer tx.Rollback(ctx)

		metaSlot, metaLSN, metaTables, metaPubCommit, err := queries.GetCDCMetadata(ctx, tx, publication)
		if err != nil {
			logger.Error("failed to get cdc metadata: %v", err)
			startLSNStr = ""
			return
		}
		startLSNStr = metaLSN
		pubCommitLSNStr = metaPubCommit
		tables = metaTables
		if metaSlot != "" {
			slotName = metaSlot
		}
	}()

	if startLSNStr == "" {
		logger.Error("Could not retrieve LSN. Aborting CDC processing for this node.")
		return fmt.Errorf("Could not retrieve LSN. Aborting CDC processing for this node.")
	}

	startLSN, err := pglogrepl.ParseLSN(startLSNStr)
	if err != nil {
		logger.Error("failed to parse lsn: %v", err)
		return fmt.Errorf("failed to parse lsn: %v", err)
	}

	// Publication-commit guard. If metadata records the LSN at which the
	// publication was committed during MtreeInit, refuse to start a stream
	// from any LSN strictly older than that — pgoutput's historical
	// catalog snapshot would not yet contain the publication and the
	// stream would abort with "publication does not exist" (SQLSTATE
	// 42704).
	//
	// Empty pubCommitLSNStr means the metadata row was written by a
	// version of ACE that pre-dates this fix; we cannot check the
	// invariant and fall through with a warning.
	if pubCommitLSNStr == "" {
		logger.Warn("ace_cdc_metadata has no pub_commit_lsn for publication %s; cannot verify slot/publication ordering. If you see SQLSTATE 42704, run 'ace mtree teardown', 'ace mtree init', and 'ace mtree build' to recover", publication)
	} else {
		pubCommitLSN, err := pglogrepl.ParseLSN(pubCommitLSNStr)
		if err != nil {
			logger.Error("failed to parse pub_commit_lsn %s: %v", pubCommitLSNStr, err)
			return fmt.Errorf("failed to parse pub_commit_lsn %s: %w", pubCommitLSNStr, err)
		}
		if startLSN < pubCommitLSN {
			return fmt.Errorf(
				"ace_cdc_metadata.start_lsn (%s) is older than publication commit LSN (%s) "+
					"for slot %s; this typically indicates ace_cdc_metadata was replicated "+
					"cross-node by Spock, or the slot/metadata is from a prior init. "+
					"Run 'ace mtree teardown', 'ace mtree init', and 'ace mtree build' to recover",
				startLSN, pubCommitLSN, slotName,
			)
		}
	}

	drainTargetLSN := pglogrepl.LSN(0)
	if !continuous {
		drainTargetLSN, err = getDrainTargetLSN(ctx, pool)
		if err != nil {
			logger.Error("failed to get drain target LSN: %v", err)
			return fmt.Errorf("failed to get drain target LSN: %w", err)
		}
	}

	// A bounded drain must reach the call-time snapshot (drainTargetLSN)
	// before it may report success; otherwise UpdateMtree/DiffMtree would
	// compare a stale tree and silently miss real divergence.
	flushInterval := 10 * time.Second
	if cfg.CDCMetadataFlushSec > 0 {
		flushInterval = time.Duration(cfg.CDCMetadataFlushSec) * time.Second
	}
	flushBatchSize := FlushBatchSize
	if cfg.CDCFlushBatchSize > 0 {
		flushBatchSize = cfg.CDCFlushBatchSize
	}
	applyWindow := ApplyBatchWindow
	if cfg.CDCApplyBatchMs > 0 {
		applyWindow = time.Duration(cfg.CDCApplyBatchMs) * time.Millisecond
	}
	// Adaptive drain (bounded mode only): once a table's decoded UPDATE count
	// crosses max(adaptive_drain_min_changes, adaptive_drain_fraction * rows),
	// per-update dirty-marking for it is replaced by one MarkAllLeavesDirty +
	// bulk rehash on the next tree update. Inserts/deletes are exempt: their
	// per-block counters drive split/merge maintenance, so they are always
	// tracked individually. Measured crossover: per-PK applies cost
	// ~60us/change while a full-tree rehash costs ~a tree build, so the
	// break-even sits near 1% of table rows. Escalation can only over-mark
	// dirty blocks (leaf hashes are recomputed from live data), never miss a
	// change. A negative fraction disables escalation.
	var esc *escalator
	if !continuous && cfg.AdaptiveDrainFraction >= 0 {
		fraction := cfg.AdaptiveDrainFraction
		if fraction == 0 {
			fraction = 0.01
		}
		minChanges := int64(cfg.AdaptiveDrainMinChanges)
		if minChanges <= 0 {
			minChanges = 1000
		}
		esc = newEscalator(minChanges, fraction, func(schema, table string) int64 {
			rows, err := queries.GetRowCountEstimateFromMetadata(ctx, pool, schema, table)
			if err != nil {
				logger.Warn("adaptive drain: no row estimate for %s.%s (using min-changes floor): %v", schema, table, err)
				return 0
			}
			return rows
		})
	}

	opts := pglogrepl.StartReplicationOptions{
		PluginArgs: []string{
			"proto_version '1'",
			fmt.Sprintf("publication_names '%s'", publication),
		},
	}

	connect := func(ctx context.Context, start pglogrepl.LSN) (replConn, time.Duration, error) {
		c, err := auth.GetReplModeConnection(nodeInfo)
		if err != nil {
			return nil, 0, fmt.Errorf("failed to get replication connection: %w", err)
		}
		interval := readStatusInterval(ctx, c)

		if err := pglogrepl.StartReplication(ctx, c, slotName, start, opts); err != nil {
			c.Close(context.Background())
			// If listen acquired the slot in the race window after the up-front
			// check, surface it as ErrSlotBusy so a bounded caller skips rather
			// than fails. (Continuous mode just retries via its reconnect loop.)
			if isSlotBusyErr(err) {
				return nil, 0, fmt.Errorf("%w: %v", ErrSlotBusy, err)
			}
			return nil, 0, fmt.Errorf("StartReplication failed: %w", err)
		}
		logger.Info("Logical replication started on slot %s from LSN %s", slotName, start)
		return pgReplConn{conn: c}, interval, nil
	}

	// Best-effort cooperation with a running `mtree listen`: a bounded drain
	// cannot attach to a slot that listen already holds (PostgreSQL allows one
	// active consumer per slot). Detect that up front and return ErrSlotBusy so
	// the caller can skip this node's drain instead of failing. Continuous mode
	// is the legitimate slot owner and is exempt.
	if !continuous {
		if pid, perr := queries.GetActiveSlotPID(ctx, pool, slotName); perr != nil {
			return fmt.Errorf("failed to check replication slot status: %w", perr)
		} else if pid != nil {
			return fmt.Errorf("%w (slot %s, pid %d)", ErrSlotBusy, slotName, *pid)
		}
	}

	// A continuous stream keeps the changes of a tree whose lock a command
	// holds in the spool of the slot of the node. A bounded drain only
	// applies what a listener left there, so that the tree that its command
	// writes has these changes. Both apply the spool before the first change
	// of the stream.
	nodeName := nodeInfo.Name
	if nodeName == "" {
		return fmt.Errorf("the node of slot %s has no name", slotName)
	}
	// The spool holds changes that the slot has confirmed, so it has a use
	// only while the slot exists. A node without the slot has lost the
	// order of its changes, or it is another server with the same system
	// identifier, such as a physical copy, and the files are of the
	// original. So without the slot the spool is not read, and its files
	// stay in place.
	slotExists, err := queries.ReplicationSlotExists(ctx, pool, slotName)
	if err != nil {
		return err
	}
	if !slotExists {
		return fmt.Errorf("the replication slot %s does not exist on node %s; its spool directory is not read", slotName, nodeName)
	}
	system, err := queries.GetSystemIdentifier(ctx, pool)
	if err != nil {
		return err
	}
	source := spoolSource{slot: slotName, node: nodeName, system: system}
	sp, err := openSlotSpool(cfg.SpoolDir, cfg.SpoolMaxMB, flushBatchSize, source, mtreeSchema, continuous)
	if err != nil {
		// Another process works with the spool of the slot: for a
		// bounded drain this is the same as a busy slot.
		if !continuous && errors.Is(err, errSpoolBusy) {
			return fmt.Errorf("%w: %v", ErrSlotBusy, err)
		}
		return err
	}
	defer sp.close()
	// The marks on the server show the spool files that a listener of the
	// slot wrote. A mark whose file is not in this spool gets all leaves of
	// its tree marked dirty, also when this drain has no spool directory at
	// all.
	hasMarks, err := queries.SpoolMarkTableExists(ctx, pool, mtreeSchema)
	if err != nil {
		return err
	}
	if !hasMarks {
		return fmt.Errorf("the schema %s on node %s has no table of spool marks: an earlier version of ACE made it; mtree teardown removes all trees and their list, so first note the tables of the trees, then run mtree teardown and mtree init and build each tree again", mtreeSchema, nodeName)
	}
	marks, err := queries.GetSpoolMarks(ctx, pool, mtreeSchema, slotName)
	if err != nil {
		return err
	}
	if len(marks) > 0 && sp == nil {
		sp = newSpool("", source, mtreeSchema, 0)
	}
	if sp != nil {
		if err := sp.adoptMarks(marks); err != nil {
			return err
		}
	}
	// A bounded drain waits for the lock of each tree, because the command
	// of the drain must see these changes, and it does not stop before the
	// replay ends. A listener does not wait: a file of a locked tree stays
	// for a later replay, and the files that are left when ctx is cancelled
	// stay too.
	stop := processingCtx
	if continuous {
		stop = ctx
	}
	if sp != nil && sp.pending() {
		if err := sp.replay(processingCtx, stop, pool, !continuous); err != nil {
			return err
		}
	}
	// A listener that is stopped does not start the stream.
	if err := stop.Err(); err != nil {
		return err
	}
	// A drain with no new WAL ends only after the replay: the changes that
	// a listener left in the spool must reach the tree also when the slot
	// has nothing new to send.
	if !continuous && drainTargetLSN == startLSN {
		logger.Info("CDC already up-to-date at LSN %s; exiting", startLSN)
		return nil
	}
	// Only a listener adds to the spool. The apply of a bounded drain waits
	// for the lock of a tree.
	var applySpool *spool
	if continuous {
		applySpool = sp
	}

	s := &stream{
		continuous: continuous,
		target:     drainTargetLSN,
		batchSize:  flushBatchSize,
		window:     applyWindow,
		quiet:      time.Second,
		retryDelay: 5 * time.Second,
		esc:        esc,
		connect:    connect,
		loadKey: func(rel *pglogrepl.RelationMessage) (*tableKey, error) {
			return loadTableKey(processingCtx, pool, rel)
		},
		// processingCtx so that an apply in progress is not cancelled with
		// ctx: the drain waits for it to finish. Only the wait of a
		// listener for the lock of a tree stops with ctx, so that a
		// command that holds the lock does not delay the stop.
		apply: func(item applyItem) error {
			return applyItemToTrees(processingCtx, ctx, pool, mtreeSchema, item, applySpool)
		},
	}
	if applySpool != nil {
		s.idle = func() error {
			if !applySpool.pending() {
				return nil
			}
			return applySpool.replay(processingCtx, ctx, pool, false)
		}
	}
	if !continuous {
		s.checkpoint = func(pos pglogrepl.LSN) error {
			return flushMetadata(processingCtx, pool, publication, slotName, pos, tables)
		}
	}

	// The metadata flusher of a continuous stream writes the applied
	// position. It stops when the stream ends, not only when ctx is
	// cancelled: on an error the stream ends while ctx is still alive, and
	// the wait for the flusher must not block the return of the error.
	lastFlushedLSN := startLSN
	metaCtx, stopMeta := context.WithCancel(ctx)
	defer stopMeta()
	var metaWg sync.WaitGroup
	if continuous {
		metaWg.Add(1)
		go func() {
			defer metaWg.Done()
			ticker := time.NewTicker(flushInterval)
			defer ticker.Stop()
			for {
				select {
				case <-metaCtx.Done():
					return
				case <-ticker.C:
					current := s.appliedLSN()
					if current > lastFlushedLSN {
						if err := flushMetadata(metaCtx, pool, publication, slotName, current, tables); err != nil {
							logger.Warn("failed to periodically flush CDC metadata: %v", err)
						} else {
							lastFlushedLSN = current
						}
					}
				}
			}
		}()
	}

	reachedTarget, err := s.run(ctx, startLSN)
	stopMeta()
	metaWg.Wait()
	appliedLSN := s.appliedLSN()

	if continuous {
		// The applied position is safe to write after any end of the
		// stream. ctx may be cancelled here, so the write does not use it.
		if appliedLSN > lastFlushedLSN {
			flushCtx, cancel := context.WithTimeout(processingCtx, 10*time.Second)
			if ferr := flushMetadata(flushCtx, pool, publication, slotName, appliedLSN, tables); ferr != nil {
				logger.Warn("failed to flush CDC metadata on shutdown: %v", ferr)
			}
			cancel()
		}
		if err != nil && ctx.Err() != nil {
			logger.Info("Replication stopping due to context cancellation")
		}
		return err
	}

	if err != nil {
		if ctx.Err() != nil && appliedLSN < drainTargetLSN {
			return fmt.Errorf("CDC drain reached LSN %s of target %s on slot %s but did not "+
				"catch up within cdc_processing_timeout. Progress is durable: re-run "+
				"'ace mtree update' to continue draining, or raise cdc_processing_timeout to "+
				"drain in one pass (required when a single transaction is larger than the "+
				"timeout window): %w", appliedLSN, drainTargetLSN, slotName, ctx.Err())
		}
		return err
	}

	// Data-safety backstop: a bounded drain must not report success unless it
	// actually reached the call-time snapshot. If the stream ended any other
	// way without an error, fail loud rather than checkpoint a stale position
	// and let UpdateMtree/DiffMtree compare a tree that never saw the backlog.
	if !reachedTarget {
		return fmt.Errorf("CDC drain ended at LSN %s without reaching target %s on slot %s; "+
			"refusing to report a possibly-stale Merkle tree as current", appliedLSN, drainTargetLSN, slotName)
	}
	return nil
}

// openSlotSpool opens the spool of source in dir, or in the default
// directory when dir is empty. For a continuous stream it creates the
// directory, and a directory that cannot be used is an error. A bounded
// drain does not create it: with no directory there is no file to apply,
// and the result is nil. A replay of the spool puts at most batchSize
// changes in one statement.
//
// A relative dir is an error. It depends on the working directory of the
// process, so a listener and a drain with the same config could use two
// directories, and the drain would not see the changes that the listener
// confirmed to the server. A maxMB whose size in bytes does not fit in an
// int64 is an error too.
func openSlotSpool(dir string, maxMB, batchSize int, source spoolSource, mtreeSchema string, continuous bool) (*spool, error) {
	if int64(maxMB) > math.MaxInt64>>20 {
		return nil, fmt.Errorf("mtree.cdc.spool_max_mb is too large: %d", maxMB)
	}
	if dir != "" && !filepath.IsAbs(dir) {
		return nil, fmt.Errorf("mtree.cdc.spool_dir must be an absolute path, not %q", dir)
	}
	if dir == "" {
		var err error
		dir, err = defaultSpoolDir()
		if err != nil {
			if continuous {
				return nil, fmt.Errorf("%w; set mtree.cdc.spool_dir in the config", err)
			}
			logger.Debug("no spool of CDC to apply: %v", err)
			return nil, nil
		}
	}
	if !continuous {
		if _, err := os.Stat(spoolDirOf(dir, source)); errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
	}
	maxBytes := int64(0)
	if maxMB > 0 {
		maxBytes = int64(maxMB) << 20
	}
	sp, err := openSpool(dir, source, mtreeSchema, maxBytes)
	if err != nil {
		return nil, err
	}
	sp.batchSize = batchSize
	return sp, nil
}

// applyItemToTrees does the work of one item of the stream on the Merkle
// trees in one tree transaction: it marks all leaves of each table of
// item.markAll dirty and applies item.changes.
//
// The transaction first takes the lock of each tree of the item in shared
// mode. A command that writes the hashes of a tree holds its lock in
// exclusive mode. Without sp, the transaction waits for such a command. With
// sp, it does not wait: it applies the work of the trees whose lock it took,
// and after its commit it appends the work of the other trees to sp. A
// later item or an idle replay of sp applies it when the lock is free. When
// sp is full, the transaction waits as without sp, but a cancel of stop ends
// this wait: the item is then not applied, and the error stops the stream,
// so the item comes again in the next stream. A cancel of stop after the
// transaction has taken the locks does not stop it.
//
// The tree transaction is applied completely or not at all. When a
// statement fails, the server skips the rest of the batch and the
// transaction stays open in the failed state; the pool closes such a
// connection when it gets it back, so the failed transaction is rolled
// back. So the trees are as before a failed attempt, the spool has nothing
// of it, and the item can be applied again. A deadlock or a serialization
// failure, which another transaction on the tree tables can cause, is tried
// again a few times.
//
// The write to sp comes after the commit, so when it fails the trees whose
// lock was taken already have the work of the item. The error stops the
// stream, the position of the item is not saved, and the next start applies
// the item again: its inserts and deletes are added to the counters of these
// trees once more. The leaves are dirty, and their hashes are computed again
// from the table, so no change is lost.
func applyItemToTrees(ctx, stop context.Context, pool *pgxpool.Pool, mtreeSchema string, item applyItem, sp *spool) error {
	if len(item.markAll) == 0 && len(item.changes) == 0 {
		return nil
	}
	works, err := treeWorks(mtreeSchema, item)
	if err != nil {
		return err
	}
	if sp != nil && sp.pending() {
		if err := sp.replay(ctx, stop, pool, false); err != nil {
			return err
		}
	}
	wait := sp == nil || sp.full()
	var locked []bool
	var oids []uint32
	err = retryApply(ctx, "applying CDC changes", func() error {
		var err error
		switch {
		case sp == nil:
			err = sendTreeBatch(ctx, pool, works)
		case wait:
			err = sendTreeBatchWait(stop, ctx, pool, works)
		default:
			locked, oids, err = sendTreeBatchTry(ctx, pool, works, sp)
		}
		return err
	})
	if err != nil {
		return err
	}
	if !wait {
		var skipped []spoolTree
		for i, w := range works {
			if !locked[i] {
				skipped = append(skipped, spoolTree{ref: w.ref, oid: oids[i], markAll: w.markAll, changes: w.changes})
				logger.Debug("the tree of %s.%s is locked; spooling %d changes", w.ref.schema, w.ref.table, len(w.changes))
			}
		}
		if len(skipped) > 0 {
			if err := sp.add(skipped); err != nil {
				return err
			}
		}
	}
	logger.Debug("Applied %d changes of %d transactions up to XID %d", len(item.changes), item.txns, item.xid)
	return nil
}

// maxApplyAttempts is the number of attempts of one tree transaction, and
// applyRetryDelay the wait before the second attempt; each next wait is
// longer by the same time.
const (
	maxApplyAttempts = 3
	applyRetryDelay  = 100 * time.Millisecond
)

// retryApply runs apply, one tree transaction, until it succeeds, returns
// an error that is not a deadlock or a serialization failure, or has run
// maxApplyAttempts times. It returns the last error. what names the work
// in the warning before each new attempt.
func retryApply(ctx context.Context, what string, apply func() error) error {
	for attempt := 1; ; attempt++ {
		err := apply()
		if err == nil || attempt == maxApplyAttempts || !isRetryableApplyErr(err) {
			return err
		}
		logger.Warn("%s failed, trying again (attempt %d of %d): %v", what, attempt+1, maxApplyAttempts, err)
		select {
		case <-ctx.Done():
			return err
		case <-time.After(time.Duration(attempt) * applyRetryDelay):
		}
	}
}

// isRetryableApplyErr reports whether err is a deadlock or a serialization
// failure. The server rolls back the transaction of such an error, and the
// same work can succeed on a new attempt.
func isRetryableApplyErr(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	return pgErr.Code == "40P01" || pgErr.Code == "40001"
}

// beginTreeTx is the statement that begins a tree transaction. The isolation
// level is set here and not taken from the server or the role: under
// REPEATABLE READ or SERIALIZABLE the statements after the lock of the
// trees keep the snapshot of the lock statement and miss the hashes and the
// leaves that a command committed while the lock waited.
const beginTreeTx = "BEGIN ISOLATION LEVEL READ COMMITTED"

// sendTreeBatch sends the tree transaction of works to the server in one
// batch and reads its results. The first statement after BEGIN takes the
// lock of each tree of works in shared mode. It waits while a command that
// writes the hashes of a tree holds its lock, and the next statements take
// their snapshots after that command has committed.
func sendTreeBatch(ctx context.Context, pool *pgxpool.Pool, works []*treeWork) error {
	stmts := statementsOf(works, nil)
	batch := &pgx.Batch{}
	batch.Queue(beginTreeTx)
	batch.Queue(queries.LockTreesSharedSQL(), queries.TreeLockClass, treesOf(works))
	queueStatements(batch, stmts)
	batch.Queue("COMMIT")
	br := pool.SendBatch(ctx, batch)
	err := func() error {
		if _, err := br.Exec(); err != nil {
			return fmt.Errorf("failed to begin transaction for processing changes: %w", err)
		}
		if _, err := br.Exec(); err != nil {
			return fmt.Errorf("failed to lock the trees for processing changes: %w", err)
		}
		return readTreeBatch(br, stmts)
	}()
	if cerr := br.Close(); err == nil && cerr != nil {
		err = fmt.Errorf("failed to apply CDC changes: %w", cerr)
	}
	return err
}

// sendTreeBatchWait sends the tree transaction of works to the server in two
// batches. The first begins the transaction and takes the lock of each tree
// of works in shared mode. It waits while a command that writes the hashes
// of a tree holds its lock, and a cancel of lockCtx ends this wait: the
// connection is then closed, so the transaction is rolled back with no work
// done. The second batch applies the work and commits with ctx, so a cancel
// of lockCtx does not stop it.
func sendTreeBatchWait(lockCtx, ctx context.Context, pool *pgxpool.Pool, works []*treeWork) error {
	conn, err := pool.Acquire(lockCtx)
	if err != nil {
		return fmt.Errorf("failed to get a connection for processing changes: %w", err)
	}
	// A connection in a failed or an open transaction is closed, not given
	// back to the pool.
	defer conn.Release()

	head := &pgx.Batch{}
	head.Queue(beginTreeTx)
	head.Queue(queries.LockTreesSharedSQL(), queries.TreeLockClass, treesOf(works))
	br := conn.SendBatch(lockCtx, head)
	err = func() error {
		if _, err := br.Exec(); err != nil {
			return fmt.Errorf("failed to begin transaction for processing changes: %w", err)
		}
		if _, err := br.Exec(); err != nil {
			return fmt.Errorf("failed to lock the trees for processing changes: %w", err)
		}
		return nil
	}()
	if cerr := br.Close(); err == nil && cerr != nil {
		err = fmt.Errorf("failed to lock the trees for processing changes: %w", cerr)
	}
	if err != nil {
		return err
	}

	stmts := statementsOf(works, nil)
	batch := &pgx.Batch{}
	queueStatements(batch, stmts)
	batch.Queue("COMMIT")
	br = conn.SendBatch(ctx, batch)
	err = readTreeBatch(br, stmts)
	if cerr := br.Close(); err == nil && cerr != nil {
		err = fmt.Errorf("failed to apply CDC changes: %w", cerr)
	}
	return err
}

// sendTreeBatchTry sends the tree transaction of works to the server in two
// batches. The first begins the transaction and tries to take the lock of
// each tree of works in shared mode, without a wait. The second applies the
// work of the trees whose lock it took, writes the spool marks of the other
// trees and commits. So a mark is on the server before the changes of its
// tree go to the spool file and before their position is confirmed. It
// returns, in the order of works, whether it took the lock of each tree,
// and the OID of each tree table.
func sendTreeBatchTry(ctx context.Context, pool *pgxpool.Pool, works []*treeWork, sp *spool) ([]bool, []uint32, error) {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get a connection for processing changes: %w", err)
	}
	// A connection in a failed or an open transaction is closed, not given
	// back to the pool.
	defer conn.Release()

	head := &pgx.Batch{}
	head.Queue(beginTreeTx)
	head.Queue(queries.TryLockTreesSharedSQL(), queries.TreeLockClass, treesOf(works))
	br := conn.SendBatch(ctx, head)
	locked, oids, err := func() ([]bool, []uint32, error) {
		if _, err := br.Exec(); err != nil {
			return nil, nil, fmt.Errorf("failed to begin transaction for processing changes: %w", err)
		}
		rows, err := br.Query()
		if err != nil {
			return nil, nil, fmt.Errorf("failed to try the locks of the trees: %w", err)
		}
		return queries.ReadTreeLocks(rows, len(works))
	}()
	if cerr := br.Close(); err == nil && cerr != nil {
		err = fmt.Errorf("failed to try the locks of the trees: %w", cerr)
	}
	if err != nil {
		return nil, nil, err
	}

	stmts := statementsOf(works, locked)
	batch := &pgx.Batch{}
	marks, markOIDs, markGens, err := sp.marksOf(works, locked, oids)
	if err != nil {
		return nil, nil, err
	}
	if len(marks) > 0 {
		batch.Queue(queries.AddSpoolMarksSQL(sp.mtreeSchema), sp.source.slot, marks, markOIDs, markGens, sp.dir, sp.host)
	}
	queueStatements(batch, stmts)
	batch.Queue("COMMIT")
	br = conn.SendBatch(ctx, batch)
	err = func() error {
		if len(marks) > 0 {
			if _, err := br.Exec(); err != nil {
				return fmt.Errorf("failed to add the spool marks: %w", err)
			}
		}
		return readTreeBatch(br, stmts)
	}()
	if cerr := br.Close(); err == nil && cerr != nil {
		err = fmt.Errorf("failed to apply CDC changes: %w", cerr)
	}
	if err != nil {
		return nil, nil, err
	}
	return locked, oids, nil
}

// treesOf returns the tree table of each of works, in order.
func treesOf(works []*treeWork) []string {
	trees := make([]string, len(works))
	for i, w := range works {
		trees[i] = w.tree
	}
	return trees
}

// statementsOf returns the statements of works, in order. With a non-nil
// locked, only the statements of the works whose element of locked is true.
func statementsOf(works []*treeWork, locked []bool) []treeStatement {
	var stmts []treeStatement
	for i, w := range works {
		if locked == nil || locked[i] {
			stmts = append(stmts, w.stmts...)
		}
	}
	return stmts
}

// queueStatements adds stmts to batch.
func queueStatements(batch *pgx.Batch, stmts []treeStatement) {
	for _, st := range stmts {
		// The statements have only the names of the trees, of their key
		// types and of the cast types, quoted; the keys are parameters.
		batch.Queue(st.sql, st.args...) // nosemgrep
	}
}

// treeWork is the work of an item on one tree: its statements, and the same
// work in the form of the spool.
type treeWork struct {
	ref     tableRef
	tree    string
	stmts   []treeStatement
	markAll bool
	changes []queries.MtreeKeyChange
}

// treeStatement is one statement of the tree transaction of an item.
type treeStatement struct {
	sql  string
	args []any
	// mark is the table whose leaves the statement marks dirty, if any.
	mark *tableRef
	// failure begins the error message when the statement fails.
	failure string
}

// readTreeBatch reads the results of stmts and of the COMMIT after them, in
// order, and returns the first error.
func readTreeBatch(br pgx.BatchResults, stmts []treeStatement) error {
	marked := make([]int64, len(stmts))
	for i, st := range stmts {
		tag, err := br.Exec()
		if err != nil {
			return fmt.Errorf("%s: %w", st.failure, err)
		}
		marked[i] = tag.RowsAffected()
	}
	if _, err := br.Exec(); err != nil {
		return fmt.Errorf("failed to commit CDC changes: %w", err)
	}
	for i, st := range stmts {
		if st.mark != nil {
			logger.Info("marked all %d blocks of %s.%s dirty for rehash on next tree update", marked[i], st.mark.schema, st.mark.table)
		}
	}
	return nil
}

// getDrainTargetLSN returns the snapshot position a bounded drain must reach
// before it is considered caught up. Two requirements shape it:
//
//   - It must cover every commit visible to readers at call time. The flush
//     LSN alone does not: transactions applied by Spock commit asynchronously
//     (synchronous_commit=off), so a row can be visible while its commit
//     record is still ahead of the flush pointer, and a flush-LSN target
//     would let the drain stop before covering it.
//   - It must be reachable by the walsender, whose send pointer is capped by
//     *flushed* WAL. The raw insert LSN is not always reachable: the WAL
//     writer flushes partial pages only up to the last async commit, so an
//     insert-LSN target behind a non-commit tail record could stall the
//     drain until the next checkpoint.
//
// Both are satisfied by nudging a trivial committing transaction and reading
// the insert LSN in the same statement: every previously visible commit sits
// at or below the captured position, and the nudge's own commit record lands
// just above it, guaranteeing the WAL writer flushes past the target within
// one wal_writer_delay in every synchronous_commit configuration.
func getDrainTargetLSN(ctx context.Context, pool *pgxpool.Pool) (pglogrepl.LSN, error) {
	var lsnStr string
	var xid int64
	err := pool.QueryRow(ctx, "SELECT pg_current_wal_insert_lsn(), txid_current()").Scan(&lsnStr, &xid)
	if err != nil {
		return 0, fmt.Errorf("failed to fetch drain target LSN: %w", err)
	}
	if lsnStr == "" {
		return 0, fmt.Errorf("pg_current_wal_insert_lsn returned empty string")
	}
	lsn, err := pglogrepl.ParseLSN(lsnStr)
	if err != nil {
		return 0, fmt.Errorf("failed to parse drain target LSN %s: %w", lsnStr, err)
	}
	return lsn, nil
}

// flushMetadata persists drain progress (slot, tracked tables, and the
// last-applied LSN) to ace_cdc_metadata in its own transaction.
func flushMetadata(ctx context.Context, pool *pgxpool.Pool, publication, slotName string, lsn pglogrepl.LSN, tables []string) error {
	if tables == nil {
		tables = []string{}
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("failed to begin metadata update transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	if err := queries.UpdateCDCMetadata(ctx, tx, publication, slotName, lsn.String(), tables); err != nil {
		return fmt.Errorf("failed to update cdc metadata: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("failed to commit cdc metadata update: %w", err)
	}

	return nil
}

// mtreeOps maps the operation of a change to the operation of the counters of
// the tree.
var mtreeOps = map[string]string{
	"INSERT": queries.MtreeOpInsert,
	"UPDATE": queries.MtreeOpUpdate,
	"DELETE": queries.MtreeOpDelete,
}

// treeWorks returns the work of item on each of its trees, in the order of
// the first work on each tree: one mark of all leaves for each table of
// item.markAll, and one update of the counters for each table and primary
// key of item.changes, with all keys of the item for it. The counter update
// adds the changes of each leaf together, so many changes of one leaf in one
// statement count as many.
func treeWorks(mtreeSchema string, item applyItem) ([]*treeWork, error) {
	var works []*treeWork
	byTree := make(map[string]*treeWork)
	workOf := func(ref tableRef) *treeWork {
		// Sanitized: the mtree table is created quoted/case-preserved.
		tree := pgx.Identifier{mtreeSchema, fmt.Sprintf("ace_mtree_%s_%s", ref.schema, ref.table)}.Sanitize()
		w := byTree[tree]
		if w == nil {
			w = &treeWork{ref: ref, tree: tree}
			byTree[tree] = w
			works = append(works, w)
		}
		return w
	}

	for i := range item.markAll {
		t := &item.markAll[i]
		w := workOf(*t)
		sql, err := queries.MarkAllLeavesDirtySQL(w.tree)
		if err != nil {
			return nil, err
		}
		w.markAll = true
		w.stmts = append(w.stmts, treeStatement{
			sql:     sql,
			mark:    t,
			failure: fmt.Sprintf("failed to mark all leaves dirty for %s.%s", t.schema, t.table),
		})
	}

	// The changes of a table are grouped by its primary key as well: a change
	// of the table in the middle of a batch can give it another key.
	type group struct {
		schema string
		table  string
		pkey   *tableKey
	}
	var order []group
	groups := make(map[group][]queries.MtreeKeyChange)
	for _, change := range item.changes {
		op, ok := mtreeOps[change.operation]
		if !ok {
			return nil, fmt.Errorf("unknown operation %q of a change on %s.%s", change.operation, change.schema, change.table)
		}
		g := group{schema: change.schema, table: change.table, pkey: change.pkey}
		if _, ok := groups[g]; !ok {
			order = append(order, g)
		}
		groups[g] = append(groups[g], queries.MtreeKeyChange{Op: op, Key: change.key})
	}
	for _, g := range order {
		w := workOf(tableRef{schema: g.schema, table: g.table})
		// Sanitized: the key type is created quoted.
		keyType := pgx.Identifier{mtreeSchema, fmt.Sprintf("%s_%s_key_type", g.schema, g.table)}.Sanitize()
		sql, args, err := queries.UpdateMtreeCountersSQL(w.tree, keyType, g.pkey.castTypes, groups[g])
		if err != nil {
			return nil, err
		}
		w.changes = append(w.changes, groups[g]...)
		w.stmts = append(w.stmts, treeStatement{
			sql:     sql,
			args:    args,
			failure: fmt.Sprintf("failed to update mtree counters for %s", w.tree),
		})
	}
	return works, nil
}

// loadTableKey reads the primary key of the table of rel and the cast types
// of its columns from the catalog, and finds the key columns among the
// columns of rel.
//
// If no table has the name of rel now, the result is a nil key and no error.
// The table was dropped or renamed after the change, and the tree with its
// name has no table to compare with.
//
// The replica identity of the table must have the columns of the primary key
// and no others: REPLICA IDENTITY DEFAULT, or USING INDEX on an index with
// the same columns. A DELETE sends only the replica identity columns, so
// without a key column the leaf of the row cannot be found. Other replica
// identities, such as FULL, are not supported. FULL is checked by its mode:
// with FULL every column is an identity column, so on a table that has only
// key columns the check of the columns passes.
func loadTableKey(ctx context.Context, db queries.DBQuerier, rel *pglogrepl.RelationMessage) (*tableKey, error) {
	pk, err := queries.GetPrimaryKey(ctx, db, rel.Namespace, rel.RelationName)
	if err != nil {
		return nil, fmt.Errorf("primary key of %s.%s: %w", rel.Namespace, rel.RelationName, err)
	}
	if len(pk) == 0 {
		exists, err := queries.CheckTableExists(ctx, db, rel.Namespace, rel.RelationName)
		if err != nil {
			return nil, fmt.Errorf("table %s.%s: %w", rel.Namespace, rel.RelationName, err)
		}
		if !exists {
			return nil, nil
		}
		return nil, fmt.Errorf("%s.%s has no primary key", rel.Namespace, rel.RelationName)
	}
	castTypes, err := queries.GetCastTypes(ctx, db, rel.Namespace, rel.RelationName)
	if err != nil {
		return nil, fmt.Errorf("cast types of %s.%s: %w", rel.Namespace, rel.RelationName, err)
	}
	return matchTableKey(rel, pk, castTypes)
}

// matchTableKey finds the primary key columns pk among the columns of rel by
// name. pk and castTypes come from the catalog now; castTypes has the cast
// type of every column.
//
// The identity columns of rel must be exactly the columns of pk, or the
// result is an error. rel describes the table at the commit of the change,
// so the check also fails when the names of the key columns changed after
// that commit.
//
// XXX: rel is trusted to describe the same table as the tree. A change of the
// primary key columns that keeps their names, such as a key column dropped
// and added again, is not seen here.
func matchTableKey(rel *pglogrepl.RelationMessage, pk []string, castTypes map[string]string) (*tableKey, error) {
	if rel.ReplicaIdentity == 'f' {
		return nil, fmt.Errorf("the replica identity of %s.%s is FULL, which is not supported; "+
			"use REPLICA IDENTITY DEFAULT, or USING INDEX on an index with exactly the columns of the primary key",
			rel.Namespace, rel.RelationName)
	}
	var identity []string
	for _, col := range rel.Columns {
		if col.Flags&1 != 0 {
			identity = append(identity, col.Name)
		}
	}
	if !sameColumns(identity, pk) {
		return nil, fmt.Errorf("the replica identity of %s.%s has the columns (%s) in the change, but its primary key has the columns (%s); "+
			"use REPLICA IDENTITY DEFAULT, or USING INDEX on an index with exactly the columns of the primary key; "+
			"after a change of the primary key columns, run mtree teardown, mtree init, and mtree build for every table that had a tree",
			rel.Namespace, rel.RelationName, strings.Join(identity, ", "), strings.Join(pk, ", "))
	}

	k := &tableKey{pos: make([]int, len(pk)), castTypes: make([]string, len(pk))}
	for i, name := range pk {
		typ := castTypes[name]
		if typ == "" {
			return nil, fmt.Errorf("no cast type for the primary key column %s of %s.%s", name, rel.Namespace, rel.RelationName)
		}
		k.pos[i] = slices.IndexFunc(rel.Columns, func(c *pglogrepl.RelationMessageColumn) bool { return c.Name == name })
		k.castTypes[i] = typ
	}
	return k, nil
}

// sameColumns reports whether a and b have the same column names, in any
// order. The names of the columns of a table are unique.
func sameColumns(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for _, name := range a {
		if !slices.Contains(b, name) {
			return false
		}
	}
	return true
}

// keyOfChange returns the text of each primary key column of the row of a
// change, in the order of the primary key. A key column must come in the
// text format: a NULL, an unchanged TOAST value or a binary value is an
// error, because the leaf of the row cannot be found for it.
func keyOfChange(rel *pglogrepl.RelationMessage, pkey *tableKey, tup *pglogrepl.TupleData) ([]string, error) {
	if tup == nil {
		return nil, fmt.Errorf("the change has no row")
	}
	key := make([]string, len(pkey.pos))
	for i, j := range pkey.pos {
		if j >= len(tup.Columns) {
			return nil, fmt.Errorf("the row has %d columns, the relation has %d", len(tup.Columns), len(rel.Columns))
		}
		col := tup.Columns[j]
		name := rel.Columns[j].Name
		switch col.DataType {
		case pglogrepl.TupleDataTypeText:
			key[i] = string(col.Data)
		case pglogrepl.TupleDataTypeNull:
			return nil, fmt.Errorf("the primary key column %s is NULL", name)
		case pglogrepl.TupleDataTypeToast:
			return nil, fmt.Errorf("the primary key column %s is an unchanged TOAST value", name)
		default:
			return nil, fmt.Errorf("the primary key column %s has the data type %q, not text", name, col.DataType)
		}
	}
	return key, nil
}
