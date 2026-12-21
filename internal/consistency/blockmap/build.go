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
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/internal/consistency/slicer"
	auth "github.com/pgedge/ace/internal/infra/db"
	"github.com/pgedge/ace/pkg/logger"
)

// duplicateObject is the SQLSTATE of ALTER PUBLICATION ADD TABLE for a table
// that is already in the publication.
const duplicateObject = "42710"

// openTableNodes checks the options of a command on one table, opens the
// nodes and reads the table. Every node must have blockmap. The caller
// closes the pools.
func (t *Task) openTableNodes() ([]*nodeState, *tableInfo, error) {
	if err := t.validateCommon(); err != nil {
		return nil, nil, fmt.Errorf("validation failed: %w", err)
	}
	schema, table, err := splitTableName(t.QualifiedTableName)
	if err != nil {
		return nil, nil, err
	}
	t.Schema, t.Table = schema, table
	nodes, err := t.openNodes("")
	if err != nil {
		return nil, nil, err
	}
	for _, n := range nodes {
		if err := tableRefusal(n); err != nil {
			closeNodes(nodes)
			return nil, nil, err
		}
	}
	info, err := loadTable(t.Ctx, nodes, schema, table, "")
	if err != nil {
		closeNodes(nodes)
		return nil, nil, err
	}
	t.Key, t.Cols = info.key, info.cols
	return nodes, info, nil
}

// tableRefusal returns an error if blockmap does not exist on node n.
func tableRefusal(n *nodeState) error {
	if !n.exists {
		return fmt.Errorf("node %s has no blockmap; run 'blockmap init' first", n.name)
	}
	return nil
}

// Build cuts the table into blocks on the node with the most rows, hashes
// the blocks on every node and stores the block list on every node. All
// nodes get the same blocks.
//
// Build shows the claim b, and bu if the table already has a block list on
// a node, because update can work with the old block list. Build hashes
// while blockmap listen runs, but stores the block list of a node only
// while it shows s there: no other blockmap command reads the slot then,
// so no stream that does not know the new block list can skip the changes
// of the table. It waits up to SlotWait for s and never stops the command
// that has it.
func (t *Task) Build() error {
	t.command = "build"
	nodes, info, err := t.openTableNodes()
	if err != nil {
		return err
	}
	defer closeNodes(nodes)
	q := info.schema + "." + info.table
	if err := t.claimNodes(nodes, claimSet(letterBuild), q); err != nil {
		return err
	}
	replaces, err := t.hasBlockList(nodes, q)
	if err != nil {
		return err
	}
	if replaces {
		if err := t.addClaim(nodes, claimSet(letterUpdate), q); err != nil {
			return err
		}
	}
	if err := t.checkBuild(nodes, info); err != nil {
		return err
	}
	if err := t.warnStreamInUse(nodes); err != nil {
		return err
	}
	ref, err := t.referenceNode(nodes, info)
	if err != nil {
		return err
	}
	snaps, err := t.publishTable(nodes)
	if err != nil {
		return err
	}
	defer closeSnapshots(snaps)
	blocks, err := t.cutBlocks(ref, info)
	if err != nil {
		return err
	}
	logger.Info("Cut %s into %d blocks", t.QualifiedTableName, len(blocks))
	hashes, err := t.hashOnNodes(nodes, info, blocks, snaps)
	if err != nil {
		return err
	}
	return t.storeOnNodes(nodes, info, blocks, hashes, snaps)
}

// hasBlockList reports whether table q has a block list on any node. The
// command must already show b when it asks: only build and teardown-table
// add or remove a block list, and both stop while b is shown, so the answer
// stays valid for the whole run. blockmap teardown with --force ignores the
// claims and is not covered.
func (t *Task) hasBlockList(nodes []*nodeState, q string) (bool, error) {
	for _, n := range nodes {
		names, err := builtTables(t.Ctx, n.pool)
		if err != nil {
			return false, fmt.Errorf("node %s: %w", n.name, err)
		}
		if slices.Contains(names, q) {
			return true, nil
		}
	}
	return false, nil
}

// warnStreamInUse warns about each node where another blockmap command,
// such as listen, reads the slot of blockmap now. build waits for it before
// it stores the block list there, and does not stop it.
func (t *Task) warnStreamInUse(nodes []*nodeState) error {
	for _, n := range nodes {
		o, err := t.sharerOn(n, claimSet(letterStream))
		if err != nil {
			return err
		}
		if o != nil {
			logger.Warn("node %s: %s reads slot %s; after the hashing, build waits until it ends; "+
				"stop blockmap listen to let build finish, and start it again after build", n.name, o.holder(), n.slot)
		}
	}
	return nil
}

// checkBuild returns an error when the options of build are not valid, or
// the replica identity of the table on a node does not give the key of a
// change.
func (t *Task) checkBuild(nodes []*nodeState, info *tableInfo) error {
	if t.BlockSize <= 0 || t.Workers <= 0 {
		return fmt.Errorf("block size and workers must be positive")
	}
	if err := t.checkSlotWait(); err != nil {
		return err
	}
	for _, n := range nodes {
		if problem := info.shapes[n.name].IdentityProblem(); problem != "" {
			return fmt.Errorf("cannot build a block list of %s: on node %s %s; "+
				"blockmap needs REPLICA IDENTITY DEFAULT, or USING INDEX on an index with exactly the primary key columns",
				t.QualifiedTableName, n.name, problem)
		}
	}
	return nil
}

// referenceNode returns the node with the most rows of the table, by the
// estimate of the planner. build cuts the blocks there.
func (t *Task) referenceNode(nodes []*nodeState, info *tableInfo) (*nodeState, error) {
	var ref *nodeState
	var maxRows int64 = -1
	for _, n := range nodes {
		rows, err := queries.GetRowCountEstimate(t.Ctx, n.pool, info.schema, info.table)
		if err != nil {
			return nil, fmt.Errorf("node %s: failed to estimate the rows of %s: %w", n.name, t.QualifiedTableName, err)
		}
		if rows > maxRows {
			maxRows, ref = rows, n
		}
	}
	logger.Info("Using node %s to cut %s into blocks", ref.name, t.QualifiedTableName)
	return ref, nil
}

// buildSnapshot is the snapshot of one node in which build hashes the
// blocks: the snapshot that the temporary logical replication slot slot
// exports when it is created. Other sessions can take it while conn is open
// and runs no other command. point is the consistent point of the slot.
// After the hashing, build reads the changes after point from the slot.
type buildSnapshot struct {
	conn  *pgconn.PgConn
	slot  string
	name  string
	point pglogrepl.LSN
}

// publishTable adds the table to the publication of blockmap on every node
// and takes there the snapshot in which build hashes the blocks: the
// snapshot of a temporary logical slot that is created after the table
// joined the publication.
//
// PostgreSQL creates such a slot only after every transaction that was
// running at the start has ended. A change made before the table joined the
// publication is not sent through a slot, but its transaction is then
// committed, so the change is in the snapshot. A transaction that commits
// after the consistent point of the slot is not in the snapshot, and the
// slot keeps its changes for build. The caller closes the snapshots.
func (t *Task) publishTable(nodes []*nodeState) (map[string]*buildSnapshot, error) {
	snaps := map[string]*buildSnapshot{}
	for _, n := range nodes {
		if err := t.addToPublication(n); err != nil {
			closeSnapshots(snaps)
			return nil, err
		}
		s, err := t.openSnapshot(n)
		if err != nil {
			closeSnapshots(snaps)
			return nil, err
		}
		snaps[n.name] = s
	}
	return snaps, nil
}

// addToPublication adds the table of the task to the publication of
// blockmap on node n. A table that is already in it is no error.
func (t *Task) addToPublication(n *nodeState) error {
	_, err := n.pool.Exec(t.Ctx, addTableSQL(n.publication, t.Schema, t.Table))
	var pgErr *pgconn.PgError
	if err != nil && !(errors.As(err, &pgErr) && pgErr.Code == duplicateObject) {
		return fmt.Errorf("node %s: failed to add %s to publication %s: %w",
			n.name, t.QualifiedTableName, n.publication, err)
	}
	return nil
}

// openSnapshot creates a temporary logical slot on node n and returns its
// exported snapshot. The slot is dropped when the snapshot is closed.
func (t *Task) openSnapshot(n *nodeState) (*buildSnapshot, error) {
	nodeInfo := t.nodeInfo(n.name)
	if nodeInfo == nil {
		return nil, fmt.Errorf("node %s is not in the cluster of the task", n.name)
	}
	conn, err := auth.GetReplModeConnectionContext(t.Ctx, nodeInfo)
	if err != nil {
		return nil, fmt.Errorf("node %s: failed to get replication connection: %w", n.name, err)
	}
	// The session is idle while build hashes and waits for the slot of
	// blockmap. The server must not end it: that drops the temporary slot.
	if _, err := conn.Exec(t.Ctx, "SET idle_session_timeout = 0").ReadAll(); err != nil {
		closeConn(conn)
		return nil, fmt.Errorf("node %s: failed to turn off idle_session_timeout: %w", n.name, err)
	}
	logger.Info("Taking the snapshot of node %s; it waits for the transactions that run now", n.name)
	slot := buildSlotName()
	res, err := pglogrepl.CreateReplicationSlot(t.Ctx, conn, slot, "pgoutput",
		pglogrepl.CreateReplicationSlotOptions{Temporary: true, SnapshotAction: "EXPORT_SNAPSHOT", Mode: pglogrepl.LogicalReplication})
	if err != nil {
		closeConn(conn)
		return nil, fmt.Errorf("node %s: failed to create the temporary slot of build: %w", n.name, err)
	}
	snap := &buildSnapshot{conn: conn, slot: slot, name: res.SnapshotName}
	if snap.point, err = pglogrepl.ParseLSN(res.ConsistentPoint); err != nil {
		snap.close()
		return nil, fmt.Errorf("node %s: failed to parse consistent point %s: %w", n.name, res.ConsistentPoint, err)
	}
	return snap, nil
}

// nodeInfo returns the connection data of the node name of the task, or
// nil.
func (t *Task) nodeInfo(name string) map[string]any {
	for _, info := range t.ClusterNodes {
		if fmt.Sprint(info["Name"]) == name {
			return info
		}
	}
	return nil
}

// buildSlotName returns a new name for the temporary slot of a build.
func buildSlotName() string {
	return "ace_blockmap_build_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:16]
}

// closeSnapshots drops the temporary slots of the snapshots of build and
// closes their connections, so that no slot of build is left when build
// ends.
func closeSnapshots(snaps map[string]*buildSnapshot) {
	for name, s := range snaps {
		s.close()
		delete(snaps, name)
	}
}

// close drops the temporary slot of s and closes its connection. It does
// nothing when the connection is already closed, so the read of the slot
// and the end of build can both call it.
func (s *buildSnapshot) close() {
	if s.conn.IsClosed() {
		return
	}
	if err := s.dropSlot(); err != nil {
		logger.Warn("could not drop temporary slot %s: %v; the server drops it when the session ends", s.slot, err)
	}
	closeConn(s.conn)
}

// dropSlot drops the temporary slot of s on the connection of s, which owns
// it. No stream of the slot may run on that connection. The drop waits at
// most closeTimeout, so a lost node does not hold build at its end; after a
// failed drop the server drops the slot when the session ends.
func (s *buildSnapshot) dropSlot() error {
	ctx, cancel := context.WithTimeout(context.Background(), closeTimeout)
	defer cancel()
	return pglogrepl.DropReplicationSlot(ctx, s.conn, s.slot, pglogrepl.DropReplicationSlotOptions{})
}

// snapReplConn is the replConn of the read of the temporary slot of snap.
// The connection and the slot belong to snap, so Close drops the slot and
// closes the connection as snap does.
type snapReplConn struct {
	pgReplConn
	snap *buildSnapshot
}

// Close drops the temporary slot and closes the connection of snap. It does
// not use ctx: the drop and the close have their own time limits.
func (c snapReplConn) Close(ctx context.Context) error {
	c.snap.close()
	return nil
}

// hashOnNodes hashes blocks on every node at the same time, in the snapshot
// of build of each node, and returns the hashes per node.
func (t *Task) hashOnNodes(nodes []*nodeState, info *tableInfo, blocks []slicer.Block, snaps map[string]*buildSnapshot) (map[string][][]byte, error) {
	hashes := make(map[string][][]byte, len(nodes))
	var mu sync.Mutex
	var wg sync.WaitGroup
	errs := make([]error, len(nodes))
	for i, n := range nodes {
		wg.Add(1)
		go func(i int, n *nodeState) {
			defer wg.Done()
			h, err := hashBlocks(t.Ctx, n.pool, t.Workers, info, n.name, blocks, snaps[n.name].name)
			if err != nil {
				errs[i] = fmt.Errorf("node %s: %w", n.name, err)
				return
			}
			mu.Lock()
			hashes[n.name] = h
			mu.Unlock()
		}(i, n)
	}
	wg.Wait()
	return hashes, errors.Join(errs...)
}

// storeOnNodes adds s to the claim of build on every node and then stores
// the block list on every node, with one generation. It waits where another
// blockmap command shows s and keeps the nodes that it already has, so it
// stores nothing while one node is busy. Every command that waits for s
// takes it in the order of the node names: with any other order, two such
// commands could each hold s on one node and wait for each other forever.
// build keeps s until its sessions end. Its error names the nodes where it
// stored the list: the lists of the table can then come from different
// builds, and table-diff refuses them until build runs again.
func (t *Task) storeOnNodes(nodes []*nodeState, info *tableInfo, blocks []slicer.Block, hashes map[string][][]byte,
	snaps map[string]*buildSnapshot) error {
	for _, n := range sortedByName(nodes) {
		if _, err := t.takeStream(n, true); err != nil {
			return err
		}
	}
	var last time.Time
	for _, n := range nodes {
		l, err := readGeneration(t.Ctx, n.pool, n.name, info.schema, info.table)
		if err != nil {
			return err
		}
		if l.found && l.gen.After(last) {
			last = l.gen
		}
	}
	generation := newGeneration(last)
	var done []string
	for _, n := range nodes {
		if err := t.storeOnNode(n, info, blocks, hashes[n.name], snaps[n.name], generation); err != nil {
			return t.partialError(done, n.name, fmt.Errorf("node %s: %w", n.name, err))
		}
		done = append(done, n.name)
		logger.Info("Stored %d blocks of %s on node %s, generation %s",
			len(blocks), t.QualifiedTableName, n.name, generation.Format(generationLayout))
	}
	return nil
}

// errSlotInUse means that a process uses the slot of blockmap while build
// shows s.
var errSlotInUse = errors.New("a process uses the slot of blockmap")

// storeOnNode stores the block list on node n with the generation, while
// build shows s there. No other blockmap command reads the slot then, so
// the slot does not move and the position read in the transaction is where
// the next stream of the slot starts. The blocks of the changes that snap does not see and that
// come before this position are marked dirty in the same transaction, so
// the block list and these marks commit together. A process that uses the
// slot, such as one outside blockmap or a walsender that has not ended yet,
// makes build write this to the log and try again after a short pause,
// until the wait limit is over.
func (t *Task) storeOnNode(n *nodeState, info *tableInfo, blocks []slicer.Block, hashes [][]byte,
	snap *buildSnapshot, generation time.Time) error {
	for {
		var pid *int32
		err := pgx.BeginFunc(t.Ctx, n.pool, func(tx pgx.Tx) error {
			var err error
			if pid, err = queries.GetActiveSlotPID(t.Ctx, tx, n.slot); err != nil || pid != nil {
				return errors.Join(err, errSlotInUse)
			}
			target, err := slotPosition(t.Ctx, tx, n.slot)
			if err != nil {
				return err
			}
			if err := t.storeBlocks(tx, n, info, blocks, hashes, generation); err != nil {
				return fmt.Errorf("failed to store the blocks: %w", err)
			}
			if err := t.catchUp(tx, n, info, snap, target); err != nil {
				return fmt.Errorf("failed to read the changes after the snapshot of build: %w", err)
			}
			return t.checkInPublication(tx, n, info)
		})
		if pid == nil {
			return err
		}
		logger.Info("node %s: process %d uses slot %s; build waits until it ends", n.name, *pid, n.slot)
		if err := t.pauseWait(n, fmt.Sprintf("process %d", *pid)); err != nil {
			return err
		}
	}
}

// checkInPublication returns an error if the table is no longer in the
// publication of blockmap on node n. Without the table in the publication
// the changes of the table are not in the slot, so nothing would mark its
// blocks.
func (t *Task) checkInPublication(tx pgx.Tx, n *nodeState, info *tableInfo) error {
	var inPub bool
	if err := tx.QueryRow(t.Ctx, inPublicationSQL, n.publication, info.schema, info.table).Scan(&inPub); err != nil { // nosemgrep
		return err
	}
	if !inPub {
		return fmt.Errorf("%s.%s left publication %s during the build; "+
			"its changes in the meantime are not in the slot; run blockmap build again", info.schema, info.table, n.publication)
	}
	return nil
}

// catchUp marks dirty the blocks of the changes of the table that were
// committed after the consistent point of snap and before target, the
// position where the next stream of the slot of blockmap starts: the
// snapshot does not see them, and the next stream does not give them. It
// reads them from the temporary slot of snap with the code of listen, for
// this table only, and marks the blocks in tx. When the read ends, the slot
// is dropped and the connection of snap is closed.
func (t *Task) catchUp(tx pgx.Tx, n *nodeState, info *tableInfo, snap *buildSnapshot, target pglogrepl.LSN) error {
	if target <= snap.point {
		return nil
	}
	only := &node{nodeState: n, tables: map[string]*tableInfo{info.schema + "." + info.table: info}}
	only.readOIDs()
	used := false
	connect := func(ctx context.Context, from pglogrepl.LSN) (replConn, error) {
		if used {
			return nil, fmt.Errorf("the connection of temporary slot %s was lost", snap.slot)
		}
		used = true
		if err := pglogrepl.StartReplication(ctx, snap.conn, snap.slot, from, startOptions(n.publication)); err != nil {
			return nil, fmt.Errorf("failed to read temporary slot %s: %w", snap.slot, err)
		}
		return snapReplConn{pgReplConn: pgReplConn{conn: snap.conn}, snap: snap}, nil
	}
	logger.Info("node %s: reading the changes of %s from %s to %s", n.name, t.QualifiedTableName, snap.point, target)
	work := context.WithoutCancel(t.Ctx)
	s := t.newStream(work, only, false, target, connect)
	// Only the applier uses tx. The receiver reads the keys of tables on
	// other connections of the pool, so the two never use tx at once.
	l := &listener{n: only}
	s.apply = func(item applyItem) error {
		return l.markIn(work, tx, item)
	}
	reached, err := s.run(t.Ctx, snap.point)
	if err != nil {
		return err
	}
	if !reached {
		return fmt.Errorf("the stream of temporary slot %s ended at %s before %s", snap.slot, s.appliedLSN(), target)
	}
	return nil
}

// cutBlocks cuts the table into blocks on the node ref and returns them in
// key order. The first block has no start and the last block has no end.
// It returns an error if the end of a block is not the start of the next
// block.
func (t *Task) cutBlocks(ref *nodeState, info *tableInfo) ([]slicer.Block, error) {
	cfg := slicer.Config{
		Schema:    info.schema,
		Table:     info.table,
		Key:       info.key,
		CastTypes: info.castTypes[ref.name],
		BlockSize: t.BlockSize,
		Workers:   max(1, min(t.Workers/2, int(ref.pool.Config().MaxConns))),
	}
	plan, err := slicer.PlanParts(t.Ctx, ref.pool, cfg)
	if err != nil {
		return nil, fmt.Errorf("node %s: failed to plan the blocks: %w", ref.name, err)
	}
	conns, err := auth.AcquireConns(t.Ctx, ref.pool, min(cfg.Workers, len(plan.Parts), int(ref.pool.Config().MaxConns)))
	if err != nil {
		return nil, fmt.Errorf("node %s: failed to get connections for the cut: %w", ref.name, err)
	}
	out := make(chan slicer.Block, 64)
	var blocks []slicer.Block
	collected := make(chan struct{})
	go func() {
		defer close(collected)
		for b := range out {
			blocks = append(blocks, b)
		}
	}()
	_, cutErr := slicer.Cut(t.Ctx, slicer.Queriers(conns), cfg, plan, out, func(i int, _ error) { conns[i].Release() })
	close(out)
	<-collected
	if cutErr != nil {
		return nil, fmt.Errorf("node %s: failed to cut the blocks: %w", ref.name, cutErr)
	}
	order := slicer.KeyOrder(blocks)
	sorted := make([]slicer.Block, len(blocks))
	for pos, idx := range order {
		sorted[pos] = blocks[idx]
	}
	if len(sorted) == 0 {
		sorted = []slicer.Block{{}}
	}
	// The blocks cover the whole key space: the first one has no start and
	// the last one has no end.
	sorted[0].Start = nil
	sorted[len(sorted)-1].End = nil
	// The block list stores only the start of a block, and the end of a
	// block is the start of the next one. The cut must give such blocks.
	for i := 1; i < len(sorted); i++ {
		if sorted[i].Start == nil || !slices.Equal(sorted[i-1].End, sorted[i].Start) {
			return nil, fmt.Errorf("node %s: the cut gave a block that ends at %v and a next block that starts at %v",
				ref.name, sorted[i-1].End, sorted[i].Start)
		}
	}
	return sorted, nil
}

// hashBlocks hashes blocks on one node with up to workers workers, each in
// one REPEATABLE READ transaction with the snapshot snapshot, and returns
// the hashes in the order of blocks.
func hashBlocks(ctx context.Context, pool *pgxpool.Pool, workers int, info *tableInfo, node string, blocks []slicer.Block, snapshot string) ([][]byte, error) {
	out := make([][]byte, len(blocks))
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	jobs := make(chan int)
	var wg sync.WaitGroup
	var once sync.Once
	var firstErr error
	for w := 0; w < hashWorkers(workers, len(blocks), int(pool.Config().MaxConns)); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := hashWorker(ctx, pool, snapshot, info, node, blocks, jobs, out); err != nil {
				once.Do(func() { firstErr = err; cancel() })
				for range jobs {
				}
			}
		}()
	}
	for i := range blocks {
		if ctx.Err() != nil {
			break
		}
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	return out, ctx.Err()
}

// hashWorker hashes the blocks of jobs in one REPEATABLE READ transaction
// with the snapshot snapshot, and puts each hash in out.
func hashWorker(ctx context.Context, pool *pgxpool.Pool, snapshot string, info *tableInfo, node string,
	blocks []slicer.Block, jobs <-chan int, out [][]byte) error {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(ctx, setSnapshotSQL(snapshot)); err != nil { // nosemgrep
		return fmt.Errorf("failed to take the snapshot of build: %w", err)
	}
	for i := range jobs {
		h, err := queries.ComputeLeafHashes(ctx, tx, info.schema, info.table, info.key,
			info.castTypes[node], blocks[i].Start, blocks[i].End, info.cols, info.forms[node])
		if err != nil {
			return err
		}
		out[i] = h
	}
	return nil
}

// hashWorkers returns the number of hashing workers to start on a node: the
// requested number, but no more than the blocks and the conns connections
// of the pool.
func hashWorkers(workers, blocks, conns int) int {
	return max(1, min(workers, blocks, conns))
}

// storeBlocks replaces the block list of the table on node n in one
// transaction, with the generation.
func (t *Task) storeBlocks(tx pgx.Tx, n *nodeState, info *tableInfo, blocks []slicer.Block, hashes [][]byte,
	generation time.Time) error {
	shape, err := json.Marshal(info.shapes[n.name])
	if err != nil {
		return err
	}
	for _, s := range createObjectsSQL(info.schema, info.table, info.keyCols) {
		if _, err := tx.Exec(t.Ctx, s); err != nil {
			return err
		}
	}
	starts := make([][]string, len(blocks))
	for i, b := range blocks {
		starts[i] = b.Start
	}
	if err := insertBlocks(t.Ctx, tx, info, starts, hashes); err != nil {
		return err
	}
	for _, s := range indexSQL(info.schema, info.table, len(info.key)) {
		if _, err := tx.Exec(t.Ctx, s); err != nil {
			return err
		}
	}
	_, err = tx.Exec(t.Ctx, upsertMetadataSQL(), // nosemgrep
		info.schema, info.table, generation, info.key, t.BlockSize,
		blockTableBase(info.schema, info.table), queries.CurrentHashVersion, info.basis, shape)
	return err
}

// insertBlocks adds blocks to the block table: the starts, with nil for the
// open start, and the hash of each block. A nil hash gives a dirty block
// without a hash. The end of a block is the start of the next block.
func insertBlocks(ctx context.Context, tx pgx.Tx, info *tableInfo, starts [][]string, hashes [][]byte) error {
	n := len(info.key)
	cols := make([][]*string, n)
	for k := range cols {
		cols[k] = make([]*string, len(starts))
	}
	for i, s := range starts {
		for k := range s {
			cols[k][i] = &s[k]
		}
	}
	var args []any
	for _, col := range cols {
		args = append(args, col)
	}
	args = append(args, hashes)
	_, err := tx.Exec(ctx, insertBlocksSQL(info), args...) // nosemgrep
	return err
}
