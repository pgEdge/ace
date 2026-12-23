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
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"slices"
	"sort"
	"strings"
	"time"

	"runtime"
	"sync"
	"sync/atomic"

	"bytes"

	"encoding/json"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/internal/consistency/keydiff"
	"github.com/pgedge/ace/internal/consistency/slicer"
	"github.com/pgedge/ace/internal/infra/cdc"
	"github.com/pgedge/ace/internal/infra/db"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/logger"
	"github.com/pgedge/ace/pkg/taskstore"
	"github.com/pgedge/ace/pkg/types"
	"github.com/vbauerster/mpb/v8"
	"github.com/vbauerster/mpb/v8/decor"
)

// aceSchema returns the PostgreSQL schema used for merkle-tree objects.
// The value is captured from config on first call so that a mid-task
// SIGHUP reload cannot cause mixed-schema references within one task.
func (m *MerkleTreeTask) aceSchema() string {
	if m.mtreeSchema == "" {
		m.mtreeSchema = config.Get().MTree.Schema
	}
	return m.mtreeSchema
}

const (
	tableAlreadyInPublicationError = "42710"
	TempOffset                     = 1000000
)

type MerkleTreeTask struct {
	types.Task
	types.DerivedFields

	QualifiedTableName string
	DBName             string
	Nodes              string
	ClientRole         string
	InvokeMethod       string

	Analyse           bool
	Rebalance         bool
	RecreateObjects   bool // TBD
	BlockSize         int
	MaxCpuRatio       float64
	MaxConnections    int // cap on the connection pool per node; 0 = derive from MaxCpuRatio
	BatchSize         int
	Output            string
	QuietMode         bool
	RangesFile        string
	WriteRanges       bool
	OverrideBlockSize bool
	Mode              string
	NoCDC             bool
	CDCTimeoutSec     int // per-invocation CDC drain budget; 0 = use config/default
	// CDCSkippedNodes lists nodes whose CDC drain was skipped because a running `mtree listen` held the replication slot (best-effort mode).
	CDCSkippedNodes []string
	SkipDBUpdate    bool
	Until           string
	// Force makes mtree teardown remove the schema of ACE without a look
	// for other mtree commands, so it does not stop when another command
	// works on the node.
	Force bool

	untilTime *time.Time

	// runsDDL is set by the commands that run DDL on the nodes: their
	// pools turn off Spock DDL replication.
	runsDDL bool

	// held is the set of nodes and tables that the command holds, or nil.
	held *held
	// sessionTag is the last word of the application_name of the sessions
	// of the task.
	sessionTag string

	// refColTypes are the column types (format_type) of refNode, the first
	// node that the checks read. The manifest of a diff result lists them.
	// ColTypes holds the types of each node by node name.
	refColTypes map[string]string
	refNode     string
	// castTypes holds the cast types of each node by node name: the types
	// of the columns without their type modifiers. refCastTypes are those of
	// refNode.
	castTypes    map[string]map[string]string
	refCastTypes map[string]string
	// refCollations are the collations of the columns on refNode.
	refCollations map[string]string
	// hashBasis is the basis encoding of the leaf hashes for the nodes of
	// the cluster, and hashForms holds, by node name, the way each node
	// computes the row hash.
	hashBasis string
	hashForms map[string]queries.HashForm

	TaskStore     *taskstore.Store
	TaskStorePath string

	mtreeSchema string

	// MaxDiffRows bounds how many differing rows the diff collects for all
	// node pairs together. The limit is approximate: the work items in
	// progress when it is reached are compared to the end. 0 (the default)
	// is resolved from config.MTree.Diff.MaxDiffRows in DiffMtree; a
	// non-positive value after that means unlimited.
	MaxDiffRows int64

	// MaxHTMLRows limits how many entries the HTML report shows for each
	// node pair. 0 means mtree.diff.max_html_rows from the config, and if
	// that is not set either, utils.DefaultMaxHTMLRows.
	MaxHTMLRows int64
	// MaxHTMLValueLength is the number of characters of a value that the
	// HTML report shows. 0 means mtree.diff.max_html_value_length from the
	// config, and if that is not set either,
	// utils.DefaultMaxHTMLValueLength.
	MaxHTMLValueLength int64

	// KeyMapMaxMemory is the limit, in bytes, of the memory for the keys of
	// one work item while the diff looks for the differing rows. 0 means
	// mtree.diff.key_map_max_memory_mb from the settings file; a negative
	// value means no limit.
	KeyMapMaxMemory int64

	// DiffResult holds the summary of the diff. The differing rows are not
	// kept in memory: they go to the result directory, DiffResultDir.
	// DiffFilePath names the same directory. Both are empty when the diff
	// found no differences.
	DiffResult    types.DiffOutput
	DiffResultDir string
	DiffFilePath  string
	diffMutex     sync.Mutex
	// result writes the differing rows of the current diff.
	result *utils.DiffResultWriter
	// diffRows counts the differing rows of all node pairs against
	// MaxDiffRows; diffLimitHit is set when the count reaches the limit.
	diffRows     atomic.Int64
	diffLimitHit atomic.Bool
	// rangesSkipped is set when a work item is not compared because the
	// limit was reached.
	rangesSkipped atomic.Bool
	// compareErr is the first error of a range comparison. After it, no
	// worker takes another work item. Guarded by diffMutex.
	compareErr      error
	StartTime       time.Time
	NodeOriginNames map[string]map[string]string

	Ctx context.Context
}

// CompareRangesWorkItem is one key range of a node pair to compare row by
// row. The bounds of Range are the texts of the key columns. Seq is the
// position of the range in the list of the pair, in key order.
type CompareRangesWorkItem struct {
	Node1 map[string]any
	Node2 map[string]any
	Range queries.KeyRange
	Seq   int
}

type CompareRangesResult struct {
	Diffs     map[string]map[string][]map[string]any
	TotalDiff int
	Err       error
}

func (m *MerkleTreeTask) startLifecycle(taskType string, initialCtx map[string]any) (*taskstore.Recorder, time.Time) {
	start := time.Now()

	if strings.TrimSpace(m.TaskID) == "" {
		m.TaskID = uuid.NewString()
	}
	m.Task.TaskType = taskType
	m.Task.StartedAt = start
	m.Task.TaskStatus = taskstore.StatusRunning
	m.Task.ClusterName = m.ClusterName

	ctx := make(map[string]any)
	maps.Copy(ctx, initialCtx)
	if m.Mode != "" {
		ctx["mode"] = m.Mode
	}
	if m.QualifiedTableName != "" {
		ctx["qualified_table"] = m.QualifiedTableName
	}
	if m.Schema != "" {
		ctx["schema"] = m.Schema
	}
	if m.Table != "" {
		ctx["table"] = m.Table
	}
	if len(m.NodeList) > 0 {
		ctx["nodes"] = m.NodeList
	}

	var recorder *taskstore.Recorder
	if !m.SkipDBUpdate {
		rec, recErr := taskstore.NewRecorder(m.TaskStore, m.TaskStorePath)
		if recErr != nil {
			logger.Warn("mtree: unable to initialise task store (%v)", recErr)
		} else {
			recorder = rec
			if m.TaskStore == nil && rec.Store() != nil {
				m.TaskStore = rec.Store()
			}

			record := taskstore.Record{
				TaskID:      m.TaskID,
				TaskType:    taskType,
				Status:      taskstore.StatusRunning,
				ClusterName: m.ClusterName,
				SchemaName:  m.Schema,
				TableName:   m.Table,
				StartedAt:   start,
				TaskContext: ctx,
			}

			if err := recorder.Create(record); err != nil {
				logger.Warn("mtree: unable to write initial task status (%v)", err)
			}
		}
	}

	return recorder, start
}

func (m *MerkleTreeTask) finishLifecycle(recorder *taskstore.Recorder, start time.Time, statusErr error, resultCtx map[string]any) {
	finished := time.Now()
	m.Task.FinishedAt = finished
	m.Task.TimeTaken = finished.Sub(start).Seconds()

	status := taskstore.StatusFailed
	if statusErr == nil {
		status = taskstore.StatusCompleted
	}
	m.Task.TaskStatus = status

	if recorder != nil && recorder.Created() {
		ctx := make(map[string]any)
		for k, v := range resultCtx {
			ctx[k] = v
		}
		if statusErr != nil {
			ctx["error"] = statusErr.Error()
		}

		updateErr := recorder.Update(taskstore.Record{
			TaskID:      m.TaskID,
			Status:      status,
			FinishedAt:  finished,
			TimeTaken:   m.Task.TimeTaken,
			TaskContext: ctx,
		})
		if updateErr != nil {
			logger.Warn("mtree: unable to update task status (%v)", updateErr)
		}
	}

	if recorder != nil && recorder.OwnsStore() {
		storePtr := recorder.Store()
		if closeErr := recorder.Close(); closeErr != nil {
			logger.Warn("mtree: failed to close task store (%v)", closeErr)
		}
		if storePtr != nil && m.TaskStore == storePtr {
			m.TaskStore = nil
		}
	}
}

// validateWorkerLimits checks the parallelism flags and fills MaxConnections
// from mtree.max_connections in the config when the caller left it at 0.
// The cap must leave room for one worker beside the transaction that holds
// the tree, so 1 is rejected.
func (m *MerkleTreeTask) validateWorkerLimits(cfg *config.Config) error {
	if m.MaxCpuRatio > 1.0 || m.MaxCpuRatio < 0.0 {
		return fmt.Errorf("invalid value range for max_cpu_ratio")
	}
	if m.MaxConnections == 0 && cfg != nil {
		m.MaxConnections = cfg.MTree.MaxConnections
	}
	if m.MaxConnections < 0 || m.MaxConnections == 1 {
		return fmt.Errorf("max_connections must be >= 2 for mtree commands (one connection holds the tree transaction), or 0 to derive from max_cpu_ratio")
	}
	return nil
}

// workerCount turns the CPU ratio into a worker count. It is a share of the
// cores on the host running ACE, rounded the same way table-diff rounds its
// concurrency factor, and never fewer than one. maxConnections (when greater
// than zero) caps the pool per node; one connection of that pool is held by
// the transaction that owns the tree, so the workers get the rest.
func workerCount(numCPU int, ratio float64, maxConnections int) int {
	n := int(math.Round(float64(numCPU) * ratio))
	if n < 1 {
		n = 1
	}
	if maxConnections > 0 && n > maxConnections-1 {
		n = maxConnections - 1
	}
	if n < 1 {
		n = 1
	}
	return n
}

// workerCount reports how many parallel workers this task runs against each
// node and logs the result, so an operator can tell whether --max-cpu-ratio
// and --max-connections had the effect they expected.
func (m *MerkleTreeTask) workerCount(phase string) int {
	cpus := runtime.NumCPU()
	n := workerCount(cpus, m.MaxCpuRatio, m.MaxConnections)
	logger.Info("%s: using %d worker(s) (host cpus=%d, max_cpu_ratio=%.2f, max_connections=%d)",
		phase, n, cpus, m.MaxCpuRatio, m.MaxConnections)
	return n
}

// buildWorkerPlan sizes a build: hash workers per node, cutting workers on
// the reference node, and the pool opened on every node. The cutting workers
// share the reference node's pool with the hash workers and the tree
// transaction, so under --max-connections they count against the cap, and
// the hash workers give way until all three fit. A cap of 2 cannot hold one
// hash worker, one cutting worker and the transaction, so a build needs 3.
func buildWorkerPlan(numCPU int, ratio float64, maxConnections int) (hashWorkers, cutWorkers, poolSize int, err error) {
	hashWorkers = workerCount(numCPU, ratio, maxConnections)
	cutWorkers = slicer.DefaultWorkers(hashWorkers)
	if maxConnections > 0 {
		for hashWorkers > 1 && hashWorkers+cutWorkers+1 > maxConnections {
			hashWorkers--
			cutWorkers = slicer.DefaultWorkers(hashWorkers)
		}
		if hashWorkers+cutWorkers+1 > maxConnections {
			return 0, 0, 0, fmt.Errorf("max_connections must be at least %d for mtree build: one hash worker, one cutting worker and the tree transaction",
				hashWorkers+cutWorkers+1)
		}
	}
	return hashWorkers, cutWorkers, hashWorkers + cutWorkers + 1, nil
}

// diffPoolSize is the size of the one pool the diff opens per node. Every
// phase of the diff shares it: the tree traversal, the range comparison
// workers, and the stale-block refresh. Under --max-connections the pool is
// the cap, and workerCount has already left one connection of it free for
// the refresh transaction. Without a cap it is one connection per worker
// plus that one.
func diffPoolSize(numWorkers, maxConnections int) int {
	if maxConnections > 0 {
		return maxConnections
	}
	return numWorkers + 1
}

// CompareRanges row-compares the given block ranges across node pairs using
// the per-node pools in pools, keyed by node name. Workers share those pools
// rather than opening their own, so the connection count on a node never
// exceeds that pool's size.
func (m *MerkleTreeTask) CompareRanges(workItems []CompareRangesWorkItem, pools map[string]*pgxpool.Pool) {
	// Each worker here compares one block range across a node pair, so it
	// holds a connection on both nodes of the pair.
	numWorkers := m.workerCount("Comparing ranges")
	jobs := make(chan CompareRangesWorkItem, len(workItems))

	p := mpb.New(mpb.WithOutput(os.Stderr))
	bar := p.AddBar(int64(len(workItems)),
		mpb.BarRemoveOnComplete(),
		mpb.PrependDecorators(
			decor.Name("Comparing ranges:"),
			decor.CountersNoUnit(" %d / %d"),
		),
		mpb.AppendDecorators(
			decor.Elapsed(decor.ET_STYLE_GO),
			decor.Name(" | "),
			decor.OnComplete(decor.AverageETA(decor.ET_STYLE_GO), "done"),
		),
	)

	var wg sync.WaitGroup
	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go m.compareRangesWorker(&wg, jobs, bar, pools)
	}

	for _, item := range workItems {
		jobs <- item
	}
	close(jobs)

	wg.Wait()
	p.Wait()
}

// compareRangesWorker drains jobs, comparing each range on the two nodes
// of its pair through the shared per-node pools. After the first error of
// any worker, or when the differing rows reach MaxDiffRows, it takes no more
// work items; the items left are only counted on the progress bar.
func (m *MerkleTreeTask) compareRangesWorker(wg *sync.WaitGroup, jobs <-chan CompareRangesWorkItem, bar *mpb.Bar, pools map[string]*pgxpool.Pool) {
	defer wg.Done()

	for work := range jobs {
		if m.compareStopped() {
			if m.diffLimitHit.Load() {
				m.rangesSkipped.Store(true)
			}
			bar.Increment()
			continue
		}
		nodePairKey := fmt.Sprintf("%s/%s", work.Node1["Name"], work.Node2["Name"])

		node1Name := work.Node1["Name"].(string)
		pool1, ok := pools[node1Name]
		if !ok {
			m.recordCompareErr(fmt.Errorf("no connection pool for node %s; cannot compare %s", node1Name, nodePairKey))
			bar.Increment()
			continue
		}

		node2Name := work.Node2["Name"].(string)
		pool2, ok := pools[node2Name]
		if !ok {
			m.recordCompareErr(fmt.Errorf("no connection pool for node %s; cannot compare %s", node2Name, nodePairKey))
			bar.Increment()
			continue
		}

		if err := m.processWorkItem(work, pool1, pool2); err != nil {
			m.recordCompareErr(fmt.Errorf("compare %s: %w", nodePairKey, err))
		}
		bar.Increment()
	}
}

// recordCompareErr keeps the first error of a range comparison.
func (m *MerkleTreeTask) recordCompareErr(err error) {
	m.diffMutex.Lock()
	defer m.diffMutex.Unlock()
	if m.compareErr == nil {
		m.compareErr = err
	} else {
		logger.Debug("mtree table-diff: another comparison error: %v", err)
	}
}

// firstCompareErr returns the first error of a range comparison, or nil.
func (m *MerkleTreeTask) firstCompareErr() error {
	m.diffMutex.Lock()
	defer m.diffMutex.Unlock()
	return m.compareErr
}

// compareStopped tells whether the workers must take no more work items.
func (m *MerkleTreeTask) compareStopped() bool {
	return m.diffLimitHit.Load() || m.firstCompareErr() != nil || (m.Ctx != nil && m.Ctx.Err() != nil)
}

// countDiffRows adds the differing rows of one work item to the count of the
// diff and sets the limit flag when the count reaches MaxDiffRows.
func (m *MerkleTreeTask) countDiffRows(n int) {
	if n <= 0 || m.MaxDiffRows <= 0 {
		return
	}
	if m.diffRows.Add(int64(n)) >= m.MaxDiffRows && m.diffLimitHit.CompareAndSwap(false, true) {
		logger.Warn("mtree table-diff: reached max_diff_rows limit (%d); the ranges that are not compared yet are skipped", m.MaxDiffRows)
	}
}

// processWorkItem compares the rows of the mismatched leaf ranges in work on
// two nodes and records the rows that differ. Each node sends the key and a
// short row hash of every row in these ranges; full rows are read only for
// the keys that differ.
func (m *MerkleTreeTask) processWorkItem(work CompareRangesWorkItem, pool1, pool2 *pgxpool.Pool) error {
	logger.Debug("Processing range %d for %s and %s", work.Seq, work.Node1["Name"], work.Node2["Name"])
	node1Name, _ := work.Node1["Name"].(string)
	node2Name, _ := work.Node2["Name"].(string)

	// Stable per-pair key: getNodePairs emits each pair once in a fixed order,
	// so this is not canonicalised (unlike table_diff.pairKeyFor).
	nodePairKey := fmt.Sprintf("%s/%s", work.Node1["Name"], work.Node2["Name"])

	// The row read of each node casts the key texts to the types of that
	// node. The leaves have no row counts, so the first node is the build
	// side, and the memory limit is checked only while the keys are read.
	// mtree refuses inheritance parents, so there are no children to scan.
	s1 := keydiff.Side{Name: node1Name, Conn: pool1, CastTypes: m.nodeCastTypes(node1Name), HashForm: m.hashForms[node1Name]}
	s2 := keydiff.Side{Name: node2Name, Conn: pool2, CastTypes: m.nodeCastTypes(node2Name), HashForm: m.hashForms[node2Name]}
	tbl := keydiff.Table{Schema: m.Schema, Name: m.Table, Key: m.Key, Cols: m.Cols}
	until := queries.CommitTimestampFilter(m.untilTime)
	block := keydiff.Block{Range: work.Range, Filter: until, ReadFilter: until}
	out := m.result.OpenBlock(nodePairKey, node1Name, node2Name, 0, work.Seq)
	res, err := keydiff.Compare(m.Ctx, tbl, block, s1, s2, keydiff.Options{
		MaxMemory: m.keyMapMaxMemory(),
	}, keydiff.BlockSink(out, m.entryRow(node1Name), m.entryRow(node2Name)))
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		var me *keydiff.MemoryLimitError
		if errors.As(err, &me) {
			err = fmt.Errorf("%w; raise %s or use smaller blocks", err, keyMapMaxMemorySetting)
		}
		return fmt.Errorf("compare rows of %s.%s in range %d on %s and %s: %w",
			m.Schema, m.Table, work.Seq, node1Name, node2Name, err)
	}
	logger.Debug("[%s vs %s] range %d: %d differing keys (map on %s)",
		node1Name, node2Name, work.Seq, res.DiffKeys, res.BuildNode)
	if n := res.Count(); n > 0 {
		m.diffMutex.Lock()
		m.DiffResult.Summary.DiffRowsCount[nodePairKey] += n
		m.diffMutex.Unlock()
		m.countDiffRows(n)
	}
	return nil
}

// nodeCastTypes returns the cast types of node, or
// those of the reference node if the checks did not read that node.
func (m *MerkleTreeTask) nodeCastTypes(node string) map[string]string {
	if t, ok := m.castTypes[node]; ok {
		return t
	}
	return m.refCastTypes
}

// entryRow returns the function that adds the spock metadata of node to a
// differing row of that node before the row is written to the block file.
func (m *MerkleTreeTask) entryRow(node string) keydiff.RowFunc {
	return func(row types.OrderedMap) types.OrderedMap {
		rowMap := utils.OrderedMapToMap(row)
		rowMap["node_origin"] = utils.TranslateNodeOrigin(rowMap["node_origin"], m.NodeOriginNames[node])
		return utils.MapToOrderedMap(utils.AddSpockMetadata(rowMap), m.Cols)
	}
}

// DefaultKeyMapMaxMemoryMB is the default limit, in megabytes, of the memory
// for the keys of one work item.
const DefaultKeyMapMaxMemoryMB = 512

const keyMapMaxMemorySetting = "mtree.diff.key_map_max_memory_mb"

// keyMapMaxMemory returns the limit, in bytes, of the memory for the keys of
// one work item. 0 means no limit, as does a setting of 0 or less.
func (m *MerkleTreeTask) keyMapMaxMemory() int64 {
	if m.KeyMapMaxMemory < 0 {
		return 0
	}
	if m.KeyMapMaxMemory > 0 {
		return m.KeyMapMaxMemory
	}
	mb := DefaultKeyMapMaxMemoryMB
	if cfg := config.Get(); cfg != nil && cfg.MTree.Diff.KeyMapMaxMemoryMB != nil {
		mb = *cfg.MTree.Diff.KeyMapMaxMemoryMB
	}
	if mb <= 0 {
		return 0
	}
	return int64(mb) << 20
}

func (m *MerkleTreeTask) loadNodeOriginNames() error {
	if m.NodeOriginNames != nil {
		return nil
	}

	m.NodeOriginNames = make(map[string]map[string]string)

	var lastErr error
	for _, nodeInfo := range m.ClusterNodes {
		nodeName, _ := nodeInfo["Name"].(string)
		if nodeName == "" {
			continue
		}
		pool, err := auth.GetClusterNodeConnection(m.Ctx, nodeInfo, m.connOpts())
		if err != nil {
			lastErr = err
			continue
		}
		names, err := queries.GetNodeOriginNames(m.Ctx, pool)
		pool.Close()
		if err != nil {
			lastErr = err
			continue
		}
		m.NodeOriginNames[nodeName] = names
	}

	if len(m.NodeOriginNames) == 0 && lastErr != nil {
		return lastErr
	}
	return nil
}

// renumberBlockRanges sets the NodePosition of each block to its index in
// ranges, and reports whether any position changed. The first block must be
// at queries.FirstBlockPosition, or it gets a lower bound and rows below its
// range_start are in no block. A ranges file can have other positions, for
// example if it was written by hand.
func renumberBlockRanges(ranges []types.BlockRange) bool {
	changed := false
	for i := range ranges {
		if ranges[i].NodePosition != int64(i) {
			ranges[i].NodePosition = int64(i)
			changed = true
		}
	}
	return changed
}

// leafOutOfOrderError reports the first leaf of a new tree that breaks the
// order of the leaves.
func (m *MerkleTreeTask) leafOutOfOrderError(pos int64) error {
	src := ""
	if m.RangesFile != "" {
		src = fmt.Sprintf(" (the ranges come from %s)", m.RangesFile)
	}
	return fmt.Errorf("leaf %d of the new tree is out of order%s: "+
		"each leaf must start where the leaf before it ends and not after its own end, "+
		"and the last leaf, and only the last leaf, must have no end", pos, src)
}

// MtreeInit creates the schema of ACE, the publication and the replication
// slot on every node of the task. It changes no node if init already ran
// on one of them.
func (m *MerkleTreeTask) MtreeInit() (err error) {
	defer m.ddlCommand()()
	recorder, start := m.startLifecycle(taskstore.TaskTypeMtreeInit, nil)
	defer func() {
		m.finishLifecycle(recorder, start, err, nil)
	}()

	if err = m.validateInit(); err != nil {
		return fmt.Errorf("validation failed: %w", err)
	}

	cfg := config.Get().MTree.CDC

	// A node where init already ran keeps its trees, its publication, its
	// slot and the list of tracked tables. Every node is checked before
	// any node is changed. A schema that init did not create is reported
	// first: it needs the user to act before any init.
	var initialised error
	for _, nodeInfo := range m.ClusterNodes {
		exists, err := m.nodeHasAceSchema(nodeInfo)
		if err != nil {
			return err
		}
		if exists && initialised == nil {
			initialised = m.alreadyInitialisedError(nodeInfo["Name"], "no node was changed")
		}
	}
	if initialised != nil {
		return initialised
	}
	for _, nodeInfo := range m.ClusterNodes {
		if err := m.initOneNode(nodeInfo, cfg.PublicationName, cfg.SlotName); err != nil {
			return err
		}
	}
	return nil
}

// nodeHasAceSchema reports whether the schema of ACE exists on the node. A
// schema that mtree init did not create is an error. It only reads the
// catalog.
func (m *MerkleTreeTask) nodeHasAceSchema(nodeInfo map[string]any) (bool, error) {
	pool, err := auth.GetClusterNodeConnection(m.Ctx, nodeInfo, m.connOpts())
	if err != nil {
		return false, fmt.Errorf("failed to get connection pool for node %s: %w", nodeInfo["Name"], err)
	}
	defer pool.Close()
	return m.checkAceSchema(pool, nodeInfo["Name"])
}

// alreadyInitialisedError is the error of mtree init on a node that has the
// schema of ACE. changed says which nodes init changed before it stopped.
func (m *MerkleTreeTask) alreadyInitialisedError(nodeName any, changed string) error {
	return fmt.Errorf("node %s: the schema %s exists: %w; %s. "+
		"HINT: to start change tracking again from nothing, run 'mtree teardown' first; it removes all trees of the node",
		nodeName, pgx.Identifier{m.aceSchema()}.Sanitize(), ErrAlreadyInitialised, changed)
}

// initRaceChanged says what an mtree init changed when another init made the
// schema of a node after the check at the start.
const initRaceChanged = "nothing was changed on this node, but the nodes before it in the command keep what init created on them"

// initOneNode runs MtreeInit on a single node in three phases:
//
//  1. Phase A (tx 1): create helpers, the CDC metadata table,
//     create the publication, and capture the publication's commit LSN.
//     Commit.
//  2. Phase B (no tx): create the logical replication slot via a fresh
//     replication-mode connection. Its consistent point is now
//     guaranteed to be > the publication's commit LSN, fixing the
//     "publication does not exist" replay error.
//  3. Phase C (tx 2): persist slot/start_lsn/pub_commit_lsn into
//     ace_cdc_metadata.
//
// Before phase A, the schema of ACE is created. A schema that exists is an
// error: either mtree init already ran on the node, or mtree init did not
// create it.
//
// Each iteration runs inside this function so deferred Close/Rollback
// calls fire per-node rather than at MtreeInit return.
func (m *MerkleTreeTask) initOneNode(nodeInfo map[string]any, publicationName, slotName string) error {
	logger.Info("Initialising Merkle tree objects on node: %s", nodeInfo["Name"])

	pool, err := auth.GetClusterNodeConnection(m.Ctx, nodeInfo, m.connOpts())
	if err != nil {
		return fmt.Errorf("failed to get connection pool for node %s: %w", nodeInfo["Name"], err)
	}
	defer pool.Close()

	exists, err := m.checkAceSchema(pool, nodeInfo["Name"])
	if err != nil {
		return err
	}
	if exists {
		return m.alreadyInitialisedError(nodeInfo["Name"], initRaceChanged)
	}
	// One transaction: no one sees the schema before it has the mark and
	// before other roles lose their privileges on it. Another mtree init
	// that runs at the same time on the node makes the schema first, and
	// CREATE SCHEMA here fails: with a duplicate schema if the other init
	// committed before, or with a unique violation on the index of schema
	// names if it committed while CREATE SCHEMA waited for it.
	err = pgx.BeginFunc(m.Ctx, pool, func(tx pgx.Tx) error {
		return queries.CreateAceSchema(m.Ctx, tx, m.aceSchema())
	})
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && (pgErr.Code == duplicateSchema ||
		(pgErr.Code == uniqueViolation && pgErr.ConstraintName == schemaNameIndex)) {
		return m.alreadyInitialisedError(nodeInfo["Name"], initRaceChanged)
	}
	if err != nil {
		return fmt.Errorf("failed to create schema %s on node %s: %w", m.aceSchema(), nodeInfo["Name"], err)
	}

	var pubCommitLSN string
	if err := func() (err error) {
		tx, err := pool.Begin(m.Ctx)
		if err != nil {
			return err
		}
		defer tx.Rollback(m.Ctx)

		if err := queries.CreateXORFunction(m.Ctx, tx); err != nil {
			return fmt.Errorf("create xor function: %w", err)
		}
		if err := queries.CreateCDCMetadataTable(m.Ctx, tx); err != nil {
			return fmt.Errorf("create cdc metadata table: %w", err)
		}
		if err := queries.CreateSpoolMarkTable(m.Ctx, tx, m.aceSchema()); err != nil {
			return err
		}
		if err := cdc.SetupPublication(m.Ctx, tx, publicationName); err != nil {
			return fmt.Errorf("setup publication: %w", err)
		}
		// Captured mid-tx after CREATE PUBLICATION, so the value is
		// strictly less than this tx's commit LSN; Phase B's slot
		// consistent_point is >= that commit LSN. listen.go's guard
		// therefore catches any start LSN that predates the publication.
		pubCommitLSN, err = queries.CurrentWalInsertLSN(m.Ctx, tx)
		if err != nil {
			return fmt.Errorf("capture publication commit LSN: %w", err)
		}
		return tx.Commit(m.Ctx)
	}(); err != nil {
		return fmt.Errorf("phase A failed on node %s: %w", nodeInfo["Name"], err)
	}

	slotLSN, err := cdc.SetupReplicationSlot(m.Ctx, nodeInfo)
	if err != nil {
		return fmt.Errorf("phase B (replication slot) failed on node %s: %w", nodeInfo["Name"], err)
	}

	if err := func() (err error) {
		tx, err := pool.Begin(m.Ctx)
		if err != nil {
			return err
		}
		defer tx.Rollback(m.Ctx)

		if err := queries.InitCDCMetadata(m.Ctx, tx,
			publicationName, slotName,
			slotLSN.String(), pubCommitLSN, []string{}); err != nil {
			return fmt.Errorf("write cdc metadata: %w", err)
		}
		return tx.Commit(m.Ctx)
	}(); err != nil {
		// Slot leak mitigation: Phase B created a slot that we failed to
		// record. A subsequent SetupReplicationSlot will drop any prior
		// slot of the same name, so a re-run reaps it — but try a best
		// effort drop here too to keep the cluster tidy.
		if dropErr := queries.DropReplicationSlot(m.Ctx, pool, slotName); dropErr != nil {
			logger.Warn("failed to drop orphaned slot %s on node %s: %v", slotName, nodeInfo["Name"], dropErr)
		}
		return fmt.Errorf("phase C failed on node %s: %w", nodeInfo["Name"], err)
	}

	logger.Info("Merkle tree objects initialised on node: %s", nodeInfo["Name"])
	return nil
}

// MtreeTeardown removes the schema of ACE, the publication and the
// replication slot from every node of the task. Without Force, it first
// makes sure that no other mtree command works on the nodes.
func (m *MerkleTreeTask) MtreeTeardown() (err error) {
	defer m.ddlCommand()()
	recorder, start := m.startLifecycle(taskstore.TaskTypeMtreeTeardown, nil)
	defer func() {
		m.finishLifecycle(recorder, start, err, nil)
	}()

	if err = m.validateInit(); err != nil {
		return fmt.Errorf("validation failed: %w", err)
	}

	// Before any node is changed, teardown makes sure that no other mtree
	// command works on the nodes, so it does not remove a tree that another
	// command works with, and it keeps the nodes for its whole run. Force
	// skips this.
	if m.Force {
		logger.Warn("mtree teardown --force: the trees are removed even if other ACE commands work with them")
	} else {
		release, holdErr := m.holdFor(cmdTeardown)
		if holdErr != nil {
			return holdErr
		}
		defer release()
		// The HTTP API checks the nodes when it takes the request, and the
		// task reads the configuration again when it runs. A node that the
		// check did not see stops the task before any node is changed.
		for _, nodeInfo := range m.ClusterNodes {
			if m.held.node(fmt.Sprint(nodeInfo["Name"])) == nil {
				return fmt.Errorf("teardown did not check node %s for other mtree commands; no node was changed", nodeInfo["Name"])
			}
		}
	}

	for _, nodeInfo := range m.ClusterNodes {
		if err = m.teardownOneNode(nodeInfo); err != nil {
			return err
		}
	}
	return nil
}

// teardownOneNode drops on one node the publication and the replication
// slot named in the configuration and the ones recorded in the schema of
// ACE, then the schema with CASCADE. The schema holds every other object of
// ACE. A schema that mtree init did not create is an error, and nothing on
// the node is changed. The check and the drop use the schema name that the
// task read once: a reload of the configuration between them must not make
// the drop hit a schema that was not checked.
func (m *MerkleTreeTask) teardownOneNode(nodeInfo map[string]any) error {
	nodeName := nodeInfo["Name"]
	// After the check of other commands, teardown works on the connection
	// of that check: the drop goes to the server that was checked, also if
	// the cluster information changed in the meantime, and it needs no
	// other connection. A node that the check did not see is not changed.
	var db queries.DBQuerier
	if m.held != nil {
		conn, err := m.heldConn(fmt.Sprint(nodeName))
		if err != nil {
			return fmt.Errorf("teardown did not check node %s for other mtree commands: %w", nodeName, err)
		}
		db = conn
	} else {
		pool, err := auth.GetClusterNodeConnection(m.Ctx, nodeInfo, m.connOpts())
		if err != nil {
			return fmt.Errorf("failed to get connection pool for node %s: %w", nodeName, err)
		}
		defer pool.Close()
		db = pool
	}

	exists, err := m.checkAceSchema(db, nodeName)
	if err != nil {
		return err
	}
	publications, slots, err := m.cdcNames(db, nodeName, exists)
	if err != nil {
		return err
	}
	if err := m.dropCDC(db, nodeName, publications, slots); err != nil {
		return err
	}
	if !exists {
		return nil
	}
	if err := queries.DropAceSchema(m.Ctx, db, m.aceSchema()); err != nil {
		return fmt.Errorf("failed to drop schema %s on node %s: %w", m.aceSchema(), nodeName, err)
	}
	logger.Info("Schema %s dropped on node: %s", m.aceSchema(), nodeName)
	return nil
}

// cdcNames returns the publications and the replication slots of ACE on a
// node: the ones named in the configuration and, if the schema of ACE
// exists, the ones recorded in it. Each name comes once.
func (m *MerkleTreeTask) cdcNames(db queries.DBQuerier, nodeName any, schemaExists bool) (publications, slots []string, err error) {
	cfg := config.Get().MTree.CDC
	publications = []string{cfg.PublicationName}
	slots = []string{cfg.SlotName}
	if schemaExists {
		recorded, err := queries.ListCDCNames(m.Ctx, db, m.aceSchema())
		if err != nil {
			return nil, nil, fmt.Errorf("node %s: %w", nodeName, err)
		}
		for _, n := range recorded {
			publications = append(publications, n.Publication)
			slots = append(slots, n.Slot)
		}
	}
	return uniqueNames(publications), uniqueNames(slots), nil
}

// dropCDC drops the publications and the replication slots on a node. A
// name that does not exist is skipped.
func (m *MerkleTreeTask) dropCDC(db queries.DBQuerier, nodeName any, publications, slots []string) error {
	for _, p := range publications {
		if err := queries.DropPublication(m.Ctx, db, p); err != nil {
			return fmt.Errorf("failed to drop publication %s on node %s: %w", p, nodeName, err)
		}
	}
	for _, s := range slots {
		if err := queries.DropReplicationSlot(m.Ctx, db, s); err != nil {
			return fmt.Errorf("failed to drop replication slot %s on node %s: %w", s, nodeName, err)
		}
	}
	logger.Info("Publication and replication slot dropped on node: %s", nodeName)
	return nil
}

// uniqueNames returns the non-empty names in their first order, each once.
func uniqueNames(names []string) []string {
	seen := map[string]bool{"": true}
	var out []string
	for _, n := range names {
		if !seen[n] {
			seen[n] = true
			out = append(out, n)
		}
	}
	return out
}

// checkAceSchema returns whether the schema of ACE exists on a node. A
// schema that exists but that mtree init did not create is an error: ACE
// does not use it and does not drop it.
func (m *MerkleTreeTask) checkAceSchema(db queries.DBQuerier, nodeName any) (bool, error) {
	exists, comment, err := queries.GetAceSchemaComment(m.Ctx, db, m.aceSchema())
	if err != nil {
		return false, fmt.Errorf("node %s: %w", nodeName, err)
	}
	if exists && comment != queries.AceSchemaComment {
		schema := pgx.Identifier{m.aceSchema()}.Sanitize()
		// The hint does not say to drop the schema: it can be a schema that
		// other objects use, such as public.
		return true, fmt.Errorf("schema %s on node %s: %w. "+
			"If an earlier release of ACE used it, remove the objects of that release on every node first, "+
			"as the mtree init page says. Otherwise set mtree.schema in ace.yaml to a schema that does not exist",
			schema, nodeName, ErrForeignSchema)
	}
	return exists, nil
}

// MtreeTeardownTable drops the Merkle tree of one table on every node: the
// tree table, the table entry in the CDC metadata, the metadata row and, for
// a composite key, the key type. Objects that do not exist are skipped, so it
// also removes what is left of a tree that cannot be used any more.
func (m *MerkleTreeTask) MtreeTeardownTable() (err error) {
	defer m.ddlCommand()()
	recorder, start := m.startLifecycle(taskstore.TaskTypeMtreeTeardownTable, nil)
	defer func() {
		m.finishLifecycle(recorder, start, err, nil)
	}()

	if err = m.validateTeardownTable(); err != nil {
		return fmt.Errorf("validation failed: %w", err)
	}

	release, err := m.holdFor(cmdTeardownTable)
	if err != nil {
		return err
	}
	defer release()

	cfg := config.Get().MTree.CDC

	for _, nodeInfo := range m.ClusterNodes {
		logger.Info("Tearing down Merkle tree objects for table '%s' on node: %s", m.QualifiedTableName, nodeInfo["Name"])

		// All work on the node goes through the connection that holds the
		// table: the pool may have no other connection.
		conn, err := m.heldConn(fmt.Sprint(nodeInfo["Name"]))
		if err != nil {
			return err
		}

		isSimple, err := queries.GetSimplePrimaryKey(m.Ctx, conn, m.Schema, m.Table)
		if err != nil {
			logger.Warn("could not determine primary key type for table %s on node %s, assuming composite: %v", m.QualifiedTableName, nodeInfo["Name"], err)
		} else {
			m.SimplePrimaryKey = isSimple
		}

		m.removeFromPublication(conn, cfg.PublicationName, nodeInfo["Name"])

		tx, err := conn.Begin(m.Ctx)
		if err != nil {
			return fmt.Errorf("failed to begin transaction on node %s: %w", nodeInfo["Name"], err)
		}
		defer tx.Rollback(m.Ctx)

		mtreeTableIdentifier := pgx.Identifier{m.aceSchema(), fmt.Sprintf("ace_mtree_%s_%s", m.Schema, m.Table)}
		mtreeTableName := mtreeTableIdentifier.Sanitize()
		err = queries.DropMtreeTable(m.Ctx, tx, mtreeTableName)
		if err != nil {
			logger.Warn("Could not drop merkle tree table '%s' on node %s (may not exist): %v", mtreeTableName, nodeInfo["Name"], err)
		} else {
			logger.Info("Merkle tree table '%s' dropped on node %s", mtreeTableName, nodeInfo["Name"])
		}

		err = queries.RemoveTableFromCDCMetadata(m.Ctx, tx, m.QualifiedTableName, cfg.PublicationName)
		if err != nil {
			logger.Warn("Could not update CDC metadata on node %s, skipping update: %v", nodeInfo["Name"], err)
		} else {
			logger.Info("CDC metadata updated to remove table %s on node %s", m.QualifiedTableName, nodeInfo["Name"])
		}

		err = queries.DeleteMetadata(m.Ctx, tx, m.Schema, m.Table)
		if err != nil {
			return fmt.Errorf("failed to delete metadata for table %s on node %s: %w", m.QualifiedTableName, nodeInfo["Name"], err)
		}
		logger.Info("Metadata for table %s deleted on node %s", m.QualifiedTableName, nodeInfo["Name"])

		if !m.SimplePrimaryKey {
			compositeTypeName := m.keyTypeName()
			err = queries.DropCompositeType(m.Ctx, tx, compositeTypeName)
			if err != nil {
				logger.Warn("Could not drop composite type '%s' on node %s (may not exist): %v", compositeTypeName, nodeInfo["Name"], err)
			} else {
				logger.Info("Composite type '%s' dropped on node %s", compositeTypeName, nodeInfo["Name"])
			}
		}

		if err := tx.Commit(m.Ctx); err != nil {
			return fmt.Errorf("failed to commit transaction on node %s: %w", nodeInfo["Name"], err)
		}

		logger.Info("Merkle tree objects for table '%s' torn down on node: %s", m.QualifiedTableName, nodeInfo["Name"])
	}
	return nil
}

// removeFromPublication takes the table out of the publication on one node.
// An earlier ACE could build a tree on an inheritance parent, and ALTER
// PUBLICATION ADD TABLE on a parent adds its children too; a child left in
// the publication without a tree makes the CDC drain fail. So a child in the
// publication goes as well, unless it has a tree of its own. Failures are
// logged, not returned, so that teardown still removes the tree.
func (m *MerkleTreeTask) removeFromPublication(db queries.DBQuerier, publication string, nodeName any) {
	exists, published, err := queries.GetPublicationRelations(m.Ctx, db, publication)
	if err != nil {
		logger.Warn("Could not remove table %s from publication %s on node %s: %v", m.QualifiedTableName, publication, nodeName, err)
		return
	}
	if !exists {
		logger.Warn("Publication %s not found on node %s, continuing...", publication, nodeName)
		return
	}
	tree, err := queries.GetRelationTree(m.Ctx, db, m.Schema, m.Table)
	if err != nil {
		logger.Warn("Could not remove table %s from publication %s on node %s: %v", m.QualifiedTableName, publication, nodeName, err)
		return
	}
	if tree == nil {
		// A dropped table is no longer in any publication.
		return
	}
	_, _, tracked, _, err := queries.GetCDCMetadata(m.Ctx, db, publication)
	if err != nil {
		// Without the list of trees, a child may have a tree of its own;
		// leave the children alone.
		logger.Warn("Could not read CDC metadata on node %s; leaving child tables of %s in publication %s: %v", nodeName, m.QualifiedTableName, publication, err)
		tree = &queries.RelationTree{Root: tree.Root}
	}

	toDrop := publicationRelsToDrop(tree, published, tracked)
	if len(toDrop) == 0 {
		logger.Info("Table %s is not in publication %s on node %s", m.QualifiedTableName, publication, nodeName)
	}
	for _, r := range toDrop {
		name := pgx.Identifier{r.Schema, r.Name}.Sanitize()
		if err := queries.AlterPublicationDropTable(m.Ctx, db, publication, name); err != nil {
			logger.Warn("Could not remove table %s from publication %s on node %s: %v", r.Qualified(), publication, nodeName, err)
		} else {
			logger.Info("Table %s removed from publication %s on node %s", r.Qualified(), publication, nodeName)
		}
	}
}

// publicationRelsToDrop returns the relations of tree that teardown-table
// takes out of the publication: the table itself, and each descendant that
// is in the publication and has no tree of its own (is not in tracked).
func publicationRelsToDrop(tree *queries.RelationTree, published []queries.RelationInfo, tracked []string) []queries.RelationInfo {
	inPub := make(map[[2]string]bool, len(published))
	for _, r := range published {
		inPub[[2]string{r.Schema, r.Name}] = true
	}
	var out []queries.RelationInfo
	if inPub[[2]string{tree.Root.Schema, tree.Root.Name}] {
		out = append(out, tree.Root)
	}
	for _, d := range tree.Descendants {
		if inPub[[2]string{d.Schema, d.Name}] && !slices.Contains(tracked, d.Qualified()) {
			out = append(out, d)
		}
	}
	return out
}

func (m *MerkleTreeTask) validateTeardownTable() error {
	if err := m.validateCommon(); err != nil {
		return err
	}
	if m.QualifiedTableName == "" {
		return fmt.Errorf("table_name is a required argument")
	}
	parts := strings.Split(m.QualifiedTableName, ".")
	if len(parts) != 2 {
		return fmt.Errorf("tableName %s must be of form 'schema.table_name'", m.QualifiedTableName)
	}
	schema, table := parts[0], parts[1]

	if err := queries.SanitiseIdentifier(schema); err != nil {
		return err
	}
	if err := queries.SanitiseIdentifier(table); err != nil {
		return err
	}
	m.Schema = schema
	m.Table = table
	return nil
}

func (m *MerkleTreeTask) GetClusterName() string              { return m.ClusterName }
func (m *MerkleTreeTask) GetDBName() string                   { return m.DBName }
func (m *MerkleTreeTask) SetDBName(name string)               { m.DBName = name }
func (m *MerkleTreeTask) GetNodes() string                    { return m.Nodes }
func (m *MerkleTreeTask) GetNodeList() []string               { return m.NodeList }
func (m *MerkleTreeTask) SetNodeList(nl []string)             { m.NodeList = nl }
func (m *MerkleTreeTask) SetDatabase(db types.Database)       { m.Database = db }
func (m *MerkleTreeTask) GetClusterNodes() []map[string]any   { return m.ClusterNodes }
func (m *MerkleTreeTask) SetClusterNodes(cn []map[string]any) { m.ClusterNodes = cn }

func (m *MerkleTreeTask) GetNode(nodeName string) (map[string]interface{}, error) {
	for _, node := range m.ClusterNodes {
		if name, ok := node["Name"].(string); ok && name == nodeName {
			return node, nil
		}
	}
	return nil, fmt.Errorf("node %s not found in cluster configuration", nodeName)
}

func NewMerkleTreeTask() *MerkleTreeTask {
	return &MerkleTreeTask{
		Task: types.Task{
			TaskID:     uuid.NewString(),
			TaskStatus: taskstore.StatusPending,
		},
		InvokeMethod: "cli",
		DerivedFields: types.DerivedFields{
			ColTypes:  make(map[string]map[string]string),
			PKeyTypes: make(map[string]string),
		},
		Ctx: context.Background(),
	}
}

// ddlCommand marks the task as running a command that runs DDL, so that
// its pools turn off Spock DDL replication. It returns the function that
// restores the mark: a task can run a DDL command and then, for example,
// an update, which must not set the Spock settings on its connections.
func (m *MerkleTreeTask) ddlCommand() func() {
	prev := m.runsDDL
	m.runsDDL = true
	return func() { m.runsDDL = prev }
}

// connOpts carries the per-node connection cap into every pool the task
// opens, so --max-connections holds for update and diff as well as build.
func (m *MerkleTreeTask) connOpts() auth.ConnectionOptions {
	return auth.ConnectionOptions{PoolSize: m.MaxConnections, SpockDDLOff: m.runsDDL}
}

func (m *MerkleTreeTask) userConnOpts() auth.ConnectionOptions {
	return auth.ConnectionOptions{
		Role:     m.ClientRole,
		PoolSize: m.MaxConnections,
	}
}
func (m *MerkleTreeTask) validateInit() error {
	return m.validateCommon()
}

func (m *MerkleTreeTask) validateCommon() error {
	if m.ClusterName == "" {
		return fmt.Errorf("cluster_name is a required argument")
	}

	nodeList, err := utils.ParseNodes(m.Nodes)
	if err != nil {
		return fmt.Errorf("nodes should be a comma-separated list of nodenames. Error: %w", err)
	}
	m.SetNodeList(nodeList)

	if len(m.GetNodeList()) > 3 {
		return fmt.Errorf("mtree-diff currently supports up to a three-way table comparison")
	}

	err = utils.ReadClusterInfo(m)
	if err != nil {
		return fmt.Errorf("error loading cluster information: %w", err)
	}

	logger.Info("Cluster %s exists", m.ClusterName)

	var clusterNodes []map[string]any
	for _, nodeMap := range m.ClusterNodes {
		if len(nodeList) > 0 {
			nameVal, _ := nodeMap["Name"].(string)
			if !utils.Contains(nodeList, nameVal) {
				continue
			}
		}
		combinedMap := make(map[string]any)
		maps.Copy(combinedMap, nodeMap)
		utils.ApplyDatabaseCredentials(combinedMap, m.Database)
		combinedMap["Host"] = nodeMap["Host"]
		clusterNodes = append(clusterNodes, combinedMap)
	}

	if m.Nodes != "all" && len(nodeList) > 1 {
		for _, n := range nodeList {
			found := false
			for _, node := range clusterNodes {
				if name, ok := node["Name"].(string); ok && name == n {
					found = true
					break
				}
			}
			if !found {
				return fmt.Errorf("specified nodename %s not present in cluster", n)
			}
		}
	} else if len(nodeList) == 0 {
		m.NodeList = []string{}
		for _, node := range clusterNodes {
			m.NodeList = append(m.NodeList, node["Name"].(string))
		}
	}

	m.ClusterNodes = clusterNodes

	return nil
}

func (m *MerkleTreeTask) Validate() error {
	if err := m.validateCommon(); err != nil {
		return err
	}
	if m.Mode == "listen" {
		return nil
	}
	cfg := config.Get().MTree.Diff

	if m.BlockSize != 0 && !m.OverrideBlockSize {
		if m.BlockSize > cfg.MaxBlockSize {
			return fmt.Errorf("block size should be <= %d", cfg.MaxBlockSize)
		}
		if m.BlockSize < cfg.MinBlockSize {
			return fmt.Errorf("block size should be >= %d", cfg.MinBlockSize)
		}
	}

	if err := m.validateWorkerLimits(config.Get()); err != nil {
		return err
	}

	if trimmed := strings.TrimSpace(m.Until); trimmed != "" {
		parsed, err := time.Parse(time.RFC3339Nano, trimmed)
		if err != nil {
			return fmt.Errorf("invalid value for --until (expected RFC3339 timestamp): %w", err)
		}
		m.untilTime = &parsed
	} else {
		m.untilTime = nil
	}

	if m.RangesFile != "" {
		if _, err := os.Stat(m.RangesFile); os.IsNotExist(err) {
			return fmt.Errorf("file %s does not exist", m.RangesFile)
		}
		// TODO: Add parsing and validation for ranges file content
	}

	parts := strings.Split(m.QualifiedTableName, ".")
	if len(parts) != 2 {
		return fmt.Errorf("tableName %s must be of form 'schema.table_name'", m.QualifiedTableName)
	}
	schema, table := parts[0], parts[1]

	// Sanitise inputs here
	if err := queries.SanitiseIdentifier(schema); err != nil {
		return err
	}
	if err := queries.SanitiseIdentifier(table); err != nil {
		return err
	}
	m.Schema = schema
	m.Table = table

	// Fast fail if the caller role cannot read the target table on any node.
	for _, nodeInfo := range m.ClusterNodes {
		pool, err := auth.GetClusterNodeConnection(m.Ctx, nodeInfo, m.userConnOpts())
		if err != nil {
			return fmt.Errorf("failed to connect to node %s for privilege check: %w", nodeInfo["Name"], err)
		}

		dbUser, _ := nodeInfo["DBUser"].(string)
		if dbUser == "" {
			dbUser = m.Database.DBUser
		}
		privs, err := queries.CheckUserPrivileges(m.Ctx, pool, dbUser, m.Schema, m.Table)
		pool.Close()
		if err != nil {
			return fmt.Errorf("failed to check user privileges on node %s: %w", nodeInfo["Name"], err)
		}
		if !privs.SchemaUsage {
			return fmt.Errorf("user \"%s\" does not have USAGE on schema \"%s\" on node \"%s\"",
				dbUser, m.Schema, nodeInfo["Name"])
		}
		if !privs.TableSelect {
			return fmt.Errorf("user \"%s\" does not have SELECT privilege on table \"%s.%s\" on node \"%s\"%s",
				dbUser, m.Schema, m.Table, nodeInfo["Name"], privs.SelectHint())
		}
	}

	return nil
}

// keyTypesMatch returns an error if a primary key column has another type
// (format_type) on node than on refNode. The key gives the bounds of the
// blocks of the tree, so a key of one node must mean the same value on every
// node: a bound cast to a shorter varchar, for example, is cut, and the block
// covers other rows on that node.
func keyTypesMatch(key []string, refTypes, types map[string]string, refNode, node string) error {
	for _, col := range key {
		if refTypes[col] != types[col] {
			return fmt.Errorf("primary key column %q has type %s on %s and %s on %s; "+
				"mtree needs the same key types on every node",
				col, refTypes[col], refNode, types[col], node)
		}
	}
	return nil
}

// addNodeColTypes keeps the column types and the cast types of node. The
// first node is the reference node. It returns an error if a key column of
// node has another type or another collation than on the reference node.
//
// The leaves of the tree are cut in the order of the key on the reference
// node, and the diff sorts the bounds of two nodes in the order of one of
// them. With another collation of the key, a range of keys holds other rows
// on another node, and the diff can miss rows.
func (m *MerkleTreeTask) addNodeColTypes(node string, colTypes, castTypes, collations map[string]string, key []string) error {
	if m.refColTypes == nil {
		m.refColTypes = colTypes
		m.refCastTypes = castTypes
		m.refCollations = collations
		m.refNode = node
	}
	m.ColTypes[node] = colTypes
	if m.castTypes == nil {
		m.castTypes = make(map[string]map[string]string)
	}
	m.castTypes[node] = castTypes
	return m.keyMatchesRef(node, colTypes, collations, key)
}

// keyMatchesRef returns an error if a key column has another type or another
// collation in colTypes and collations of node than on the reference node.
func (m *MerkleTreeTask) keyMatchesRef(node string, colTypes, collations map[string]string, key []string) error {
	if err := keyTypesMatch(key, m.refColTypes, colTypes, m.refNode, node); err != nil {
		return err
	}
	if col, a, b, ok := queries.KeyCollationMismatch(key, m.refCollations, collations); ok {
		return fmt.Errorf("primary key column %q has %s on %s and %s on %s; "+
			"mtree needs the same key collations on every node",
			col, queries.CollationText(a), m.refNode, queries.CollationText(b), node)
	}
	return nil
}

// RunChecks connects to every node and checks that a tree can be built and
// compared on the table: no partitioned table or inheritance parent, the same
// columns and key, and the same types and collations of the key columns on
// every node. With skipValidation the options are not validated first.
func (m *MerkleTreeTask) RunChecks(skipValidation bool) error {
	if !skipValidation {
		if err := m.Validate(); err != nil {
			return err
		}
	}
	var localCols, localKey []string
	m.ColTypes = make(map[string]map[string]string)
	m.refColTypes, m.refNode = nil, ""
	encodings := make(map[string]string)

	for _, nodeInfo := range m.ClusterNodes {
		nodeName, _ := nodeInfo["Name"].(string)
		pool, err := auth.GetClusterNodeConnection(m.Ctx, nodeInfo, m.connOpts())
		if err != nil {
			return fmt.Errorf("failed to get connection pool for node %s: %w", nodeInfo["Name"], err)
		}
		defer pool.Close()

		tx, err := pool.Begin(m.Ctx)
		if err != nil {
			return fmt.Errorf("failed to begin transaction for checks on node %s: %w", nodeInfo["Name"], err)
		}
		defer tx.Rollback(m.Ctx)

		tree, err := queries.GetRelationTree(m.Ctx, tx, m.Schema, m.Table)
		if err != nil {
			return fmt.Errorf("failed to read inheritance tree on node %s: %w", nodeInfo["Name"], err)
		}
		if tree == nil {
			return fmt.Errorf("table '%s' not found on %s", m.QualifiedTableName, nodeInfo["Name"])
		}
		if reason := tree.UnsupportedReason(); reason != "" {
			hint := ""
			if tree.Root.RelKind == "v" || tree.Root.RelKind == "m" {
				hint, err = queries.HotTableHint(m.Ctx, tx, m.Schema, m.Table)
				if err != nil {
					return fmt.Errorf("failed to look up the hot table for view %s on node %s: %w", m.QualifiedTableName, nodeInfo["Name"], err)
				}
			}
			return fmt.Errorf("'%s' %s (node %s).%s", m.QualifiedTableName, reason, nodeInfo["Name"], hint)
		}
		if reason := mtreeParentReason(tree); reason != "" {
			return fmt.Errorf("'%s' %s (node %s)", m.QualifiedTableName, reason, nodeInfo["Name"])
		}

		currentColsSlice, colTypes, err := queries.GetColumns(m.Ctx, tx, m.Schema, m.Table)
		if err != nil {
			return fmt.Errorf("failed to get columns on node %s: %w", nodeInfo["Name"], err)
		}
		castTypes, err := queries.GetCastTypes(m.Ctx, tx, m.Schema, m.Table)
		if err != nil {
			return fmt.Errorf("failed to get cast types on node %s: %w", nodeInfo["Name"], err)
		}
		collations, err := queries.GetCollationOrders(m.Ctx, tx, m.Schema, m.Table)
		if err != nil {
			return fmt.Errorf("failed to get collations on node %s: %w", nodeInfo["Name"], err)
		}
		currentKeySlice, err := queries.GetPrimaryKey(m.Ctx, tx, m.Schema, m.Table)
		if err != nil {
			return fmt.Errorf("failed to get primary key on node %s: %w", nodeInfo["Name"], err)
		}

		if len(currentColsSlice) == 0 {
			return fmt.Errorf("table '%s' has no columns on %s", m.QualifiedTableName, nodeInfo["Name"])
		}
		if len(currentKeySlice) == 0 {
			return fmt.Errorf("no primary key found for '%s'", m.QualifiedTableName)
		}

		if localCols == nil && localKey == nil {
			localCols, localKey = currentColsSlice, currentKeySlice
			pkeyTypes, err := queries.GetPkeyColumnTypes(m.Ctx, tx, m.Schema, m.Table, currentKeySlice)
			if err != nil {
				return fmt.Errorf("failed to get pkey column types on node %s: %w", nodeInfo["Name"], err)
			}
			m.PKeyTypes = pkeyTypes
		}

		if strings.Join(currentColsSlice, ",") != strings.Join(localCols, ",") || strings.Join(currentKeySlice, ",") != strings.Join(localKey, ",") {
			return fmt.Errorf("table schemas or primary keys do not match between nodes")
		}
		if err := m.addNodeColTypes(nodeName, colTypes, castTypes, collations, localKey); err != nil {
			return fmt.Errorf("'%s': %w", m.QualifiedTableName, err)
		}
		enc, err := queries.ServerEncoding(m.Ctx, tx)
		if err != nil {
			return fmt.Errorf("failed to get the server encoding on node %s: %w", nodeName, err)
		}
		encodings[nodeName] = enc
	}

	basis, forms, warnings, err := queries.HashForms(encodings, "")
	if err != nil {
		return err
	}
	for _, w := range warnings {
		logger.Warn("%s", w)
	}
	m.hashBasis, m.hashForms = basis, forms

	m.Cols = localCols
	m.Key = localKey
	m.SimplePrimaryKey = len(m.Key) == 1

	fmt.Println("Connections successful to all nodes in cluster.")
	fmt.Printf("Table %s is comparable across nodes.\n", m.QualifiedTableName)
	return nil
}

// mtreeParentReason says why mtree refuses a partitioned table or a table
// with inheritance children, or returns "" for any other table. CDC reports
// a change under the name of the table that stores the row, so a tree on
// the parent would not see changes in its partitions or children.
func mtreeParentReason(tree *queries.RelationTree) string {
	switch {
	case tree.Root.RelKind == "p":
		leaves := tree.HeapLeaves()
		if len(leaves) == 0 {
			return "is a partitioned table with no partitions that store rows; there is nothing to build a Merkle tree on"
		}
		return fmt.Sprintf("is a partitioned table; ACE builds Merkle trees on partitions, not on the partitioned table. Build a tree on each partition (%s), or use table-diff to compare the whole table",
			joinQualified(leaves))
	case tree.IsInherited():
		return fmt.Sprintf("has child tables through inheritance (%s); ACE does not build a Merkle tree on such a table. Use table-diff to compare it",
			joinQualified(tree.Descendants))
	}
	return ""
}

// joinQualified lists relations as "schema.name, schema.name, ...". A table
// can have thousands of partitions, so it names at most maxListed of them.
func joinQualified(rels []queries.RelationInfo) string {
	const maxListed = 5
	var names []string
	for i, r := range rels {
		if i == maxListed {
			names = append(names, fmt.Sprintf("and %d more", len(rels)-maxListed))
			break
		}
		names = append(names, r.Qualified())
	}
	return strings.Join(names, ", ")
}

// BuildMtree builds the tree of the table on every node. The leaves are cut on
// the node with the most rows, or read from the ranges file, and hashed on
// every node with the same bounds.
func (m *MerkleTreeTask) BuildMtree() (err error) {
	defer m.ddlCommand()()
	resultCtx := map[string]any{}
	initialCtx := map[string]any{
		"block_size":      m.BlockSize,
		"max_cpu_ratio":   m.MaxCpuRatio,
		"max_connections": m.MaxConnections,
		"override_block":  m.OverrideBlockSize,
		"write_ranges":    m.WriteRanges,
		"ranges_file":     m.RangesFile,
	}
	recorder, start := m.startLifecycle(taskstore.TaskTypeMtreeBuild, initialCtx)
	defer func() {
		m.finishLifecycle(recorder, start, err, resultCtx)
	}()

	var blockRanges []types.BlockRange
	var numBlocks int
	cfg := config.Get().MTree.CDC

	// Per node: numWorkers connections for hashing, one for the tree
	// transaction, and on the reference node more for the cutting workers.
	numWorkers, cutWorkers, poolSize, planErr := buildWorkerPlan(runtime.NumCPU(), m.MaxCpuRatio, m.MaxConnections)
	if planErr != nil {
		return planErr
	}
	logger.Info("mtree build: %d hash workers per node, %d cutting workers, %d connections per node (host cpus=%d, max_cpu_ratio=%.2f, max_connections=%d)",
		numWorkers, cutWorkers, poolSize, runtime.NumCPU(), m.MaxCpuRatio, m.MaxConnections)

	// The pools of the build belong to the hold of the table: the release
	// closes them. The connection that holds the table runs the tree
	// transaction.
	release, err := m.holdFor(cmdBuild)
	if err != nil {
		return err
	}
	defer release()
	pools := make(map[string]*pgxpool.Pool, len(m.ClusterNodes))
	for _, nodeInfo := range m.ClusterNodes {
		name := nodeInfo["Name"].(string)
		pool, err := m.heldPool(name)
		if err != nil {
			return err
		}
		pools[name] = pool
	}

	if m.RangesFile != "" {
		logger.Info("Reading block ranges from %s", m.RangesFile)
		data, err := os.ReadFile(m.RangesFile)
		if err != nil {
			return fmt.Errorf("failed to read ranges file: %w", err)
		}
		if err := json.Unmarshal(data, &blockRanges); err != nil {
			return fmt.Errorf("failed to unmarshal ranges file: %w", err)
		}
		if renumberBlockRanges(blockRanges) {
			logger.Warn("Block positions in %s do not go 0, 1, 2, ...; using the order of the blocks in the file instead", m.RangesFile)
		}
	}

	for _, nodeInfo := range m.ClusterNodes {
		pool := pools[nodeInfo["Name"].(string)]

		// ACE does not use a schema that mtree init did not create, and does
		// not upgrade a metadata table of an earlier release. Check every
		// node before any node is changed. The checks only read the catalog.
		// A node without a metadata table is fine: the build creates it.
		if _, err := m.checkAceSchema(pool, nodeInfo["Name"]); err != nil {
			return err
		}
		if err := queries.CheckMetadataTable(m.Ctx, pool); err != nil && !isMissingTreeErr(err) {
			return fmt.Errorf("node %s: %w", nodeInfo["Name"], err)
		}
		if m.Analyse {
			ok, err := queries.CanAnalyzeTable(m.Ctx, pool, m.Schema, m.Table)
			if err != nil {
				return fmt.Errorf("node %s: %w", nodeInfo["Name"], err)
			}
			if !ok {
				return fmt.Errorf("node %s: the role of ACE may not run ANALYZE on %s; the server would skip the table",
					nodeInfo["Name"], m.QualifiedTableName)
			}
		}
	}

	// The row estimates below read the statistics of the table, so ANALYZE
	// runs first. The user asked for fresh statistics: a failure on any
	// node stops the build.
	if m.Analyse {
		for _, nodeInfo := range m.ClusterNodes {
			name := nodeInfo["Name"].(string)
			logger.Info("Running ANALYZE on %s on node %s", m.QualifiedTableName, name)
			if err := queries.AnalyzeTable(m.Ctx, pools[name], m.Schema, m.Table); err != nil {
				return fmt.Errorf("node %s: %w", name, err)
			}
		}
	}

	logger.Info("Getting row estimates from all nodes...")
	var maxRows int64
	var refNode map[string]any
	successfulEstimates := 0
	for _, nodeInfo := range m.ClusterNodes {
		pool := pools[nodeInfo["Name"].(string)]
		count, err := queries.GetRowCountEstimate(m.Ctx, pool, m.Schema, m.Table)
		if err != nil {
			logger.Warn("Warning: Could not get row estimate from node %s: %v", nodeInfo["Name"], err)
			continue
		}
		successfulEstimates++

		// Seed refNode on the first successful estimate so an all-empty table
		// (every count == 0) still resolves a reference node instead of being
		// mistaken for a total estimate failure below.
		if refNode == nil || count > maxRows {
			maxRows = count
			refNode = nodeInfo
		}
	}

	if successfulEstimates == 0 {
		return fmt.Errorf("could not determine a reference node; failed to get row estimates from all nodes")
	}

	if maxRows == 0 {
		return fmt.Errorf("table %s has 0 rows on all nodes; add data before building a Merkle tree", m.QualifiedTableName)
	}
	refName := refNode["Name"].(string)
	logger.Info("Using node %s as the reference for defining block ranges.", refName)

	nodeNames := make([]string, 0, len(m.ClusterNodes))
	for _, nodeInfo := range m.ClusterNodes {
		nodeNames = append(nodeNames, nodeInfo["Name"].(string))
	}

	// The shape of the table on every node at the start, checked before the
	// table goes into the publication.
	startShapes, err := m.buildShapes(pools, nodeNames)
	if err != nil {
		return err
	}

	if m.RangesFile != "" {
		if err := m.checkRangesFile(pools[refName], refName, maxRows, blockRanges, startShapes[refName]); err != nil {
			return err
		}
	}

	// Add the table to the publication on every node before any leaf is
	// hashed. A later change is then in the leaf hash, in the CDC stream
	// that mtree update reads, or in both; an earlier one could be in
	// neither. CDC changes at or after the WAL position read here apply to
	// the tree.
	publicationName := cfg.PublicationName
	validFrom := make(map[string]string, len(nodeNames))
	for _, name := range nodeNames {
		err := queries.AlterPublicationAddTable(m.Ctx, pools[name], publicationName, m.QualifiedTableName)
		if err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == tableAlreadyInPublicationError {
				logger.Info("Table %s is already in publication %s on node %s", m.QualifiedTableName, publicationName, name)
			} else {
				return fmt.Errorf("failed to add table to publication on node %s: %w", name, err)
			}
		} else {
			logger.Info("Added table %s to publication %s on node %s", m.QualifiedTableName, publicationName, name)
		}
		lsn, err := queries.CurrentWalInsertLSN(m.Ctx, pools[name])
		if err != nil {
			return fmt.Errorf("failed to read the WAL position on node %s: %w", name, err)
		}
		validFrom[name] = lsn
	}

	// Leaf hashes of every node, keyed by node name and then by the index of
	// the block in blockRanges.
	var leafHashes map[string]map[int][]byte

	if len(blockRanges) > 0 {
		// Ranges from a file: hash them as they are, but the first block has
		// no lower bound (see queries.FirstBlockPosition).
		in := make(chan slicer.Block, len(blockRanges))
		for i, br := range blockRanges {
			start := queries.OpenFirstBlockStart(br.NodePosition, br.RangeStart)
			in <- slicer.Block{Seq: i, Start: start, End: br.RangeEnd}
		}
		close(in)
		_, hashes, err := m.hashBlocksOnNodes(m.Ctx, pools, nodeNames, in, numWorkers, "Computing leaf hashes:", func() {})
		if err != nil {
			return err
		}
		leafHashes = hashes
	} else {
		refPool := pools[refName]
		sliceCfg := slicer.Config{
			Schema:    m.Schema,
			Table:     m.Table,
			Key:       m.Key,
			CastTypes: m.nodeCastTypes(refName),
			BlockSize: m.BlockSize,
			Workers:   cutWorkers,
		}
		plan, err := slicer.PlanParts(m.Ctx, refPool, sliceCfg)
		if err != nil {
			return fmt.Errorf("failed to plan block boundaries on node %s: %w", refName, err)
		}
		logger.Info("Block boundaries: %s", slicer.Describe(plan, sliceCfg, refName))

		// Cut blocks on the reference node and hash them on all nodes while
		// the cut runs.
		cutCtx, cancelCut := context.WithCancel(m.Ctx)
		defer cancelCut()
		cutConns, err := auth.AcquireConns(m.Ctx, refPool, cutWorkers)
		if err != nil {
			return fmt.Errorf("failed to get a connection to node %s for the cut: %w", refName, err)
		}
		cut := make(chan slicer.Block, 4*numWorkers)
		in := make(chan slicer.Block, 4*numWorkers)
		var (
			cutStats *slicer.Stats
			cutErr   error
		)
		go func() {
			defer close(cut)
			cutStats, cutErr = slicer.Cut(cutCtx, slicer.Queriers(cutConns), sliceCfg, plan, cut,
				func(i int, _ error) { cutConns[i].Release() })
		}()
		// The first block of the slicer has no lower bound and is empty on
		// the reference node. A Merkle tree stores the first key of the
		// reference node as the range_start of its first leaf, so that block
		// is not used; the first leaf is hashed again below with no lower
		// bound instead.
		go func() {
			defer close(in)
			for b := range cut {
				if b.Start == nil {
					continue
				}
				in <- b
			}
		}()

		blocks, hashes, err := m.hashBlocksOnNodes(m.Ctx, pools, nodeNames, in, numWorkers, "Computing leaf hashes:", cancelCut)
		if err != nil {
			return err
		}
		if cutErr != nil {
			return fmt.Errorf("failed to cut block boundaries on node %s: %w", refName, cutErr)
		}
		logger.Info("Cut %s on %s", cutStats, refName)

		// Put the blocks in key order and number them.
		order := slicer.KeyOrder(blocks)

		blockRanges = make([]types.BlockRange, len(blocks))
		sorted := make(map[string]map[int][]byte, len(hashes))
		for name := range hashes {
			sorted[name] = make(map[int][]byte, len(blocks))
		}
		for pos, idx := range order {
			blockRanges[pos] = types.BlockRange{
				NodePosition: int64(pos),
				RangeStart:   blocks[idx].Start,
				RangeEnd:     blocks[idx].End,
			}
			for name, h := range hashes {
				sorted[name][pos] = h[idx]
			}
		}
		leafHashes = sorted

		// The first leaf has no lower bound (see queries.FirstBlockPosition),
		// but it was hashed with its start key, because which block comes
		// first is only known once the cut is done. Rows below that key on
		// other nodes belong to it, so hash it again without one.
		if len(blockRanges) > 0 {
			first := make(chan slicer.Block, 1)
			first <- slicer.Block{Seq: 0, End: blocks[order[0]].End}
			close(first)
			_, firstHashes, err := m.hashBlocksOnNodes(m.Ctx, pools, nodeNames, first, numWorkers, "Hashing the first leaf:", func() {})
			if err != nil {
				return err
			}
			for name, h := range firstHashes {
				leafHashes[name][queries.FirstBlockPosition] = h[0]
			}
		}

		if m.WriteRanges {
			now := time.Now().Format("20060102_150405")
			filename := fmt.Sprintf("%s_%s_%s_ranges.json", now, m.Schema, m.Table)
			data, err := json.MarshalIndent(blockRanges, "", "  ")
			if err != nil {
				return fmt.Errorf("failed to marshal block ranges: %w", err)
			}
			if err := utils.WriteFileSecure(filename, data); err != nil {
				return fmt.Errorf("failed to write block ranges to file: %w", err)
			}
			logger.Info("Block ranges written to %s", filename)
		}
	}

	numBlocks = len(blockRanges)
	if numBlocks == 0 {
		return fmt.Errorf("table %s has no rows on the reference node %s; add data before building a Merkle tree", m.QualifiedTableName, refName)
	}

	mtreeTableName := pgx.Identifier{m.aceSchema(), fmt.Sprintf("ace_mtree_%s_%s", m.Schema, m.Table)}.Sanitize()

	for _, nodeInfo := range m.ClusterNodes {
		// Per-iteration body in a closure so that defer tx.Rollback fires at
		// the end of the iteration. The transaction runs on the connection
		// that holds the table; the pools stay open until the release.
		if err := func() error {
			name := nodeInfo["Name"].(string)
			logger.Info("Processing node: %s", name)
			conn, err := m.heldConn(name)
			if err != nil {
				return err
			}

			// The leaves were hashed for the table as it was at the start. A
			// change of the table since then would be recorded as a shape
			// that the leaves do not have. The shape is read in its own
			// REPEATABLE READ transaction: under READ COMMITTED its
			// statements could see two states of the catalog. A change after
			// this read is seen by the next run, which compares the recorded
			// shape with the table.
			var shape queries.TableShape
			err = m.readShape(conn, func(tx pgx.Tx) error {
				var err error
				shape, err = queries.GetTableShape(m.Ctx, tx, m.Schema, m.Table)
				return err
			})
			if err != nil {
				return fmt.Errorf("failed to read the table on node %s: %w", name, err)
			}
			if change := shapeChange(startShapes[name], shape); change != "" {
				return fmt.Errorf("%s changed on node %s during mtree build: %s; run mtree build again", m.QualifiedTableName, name, change)
			}

			tx, err := conn.Begin(m.Ctx)
			if err != nil {
				return fmt.Errorf("failed to begin transaction on node %s: %w", name, err)
			}
			defer tx.Rollback(m.Ctx)

			slotName, startLSN, tables, _, err := queries.GetCDCMetadata(m.Ctx, tx, publicationName)
			if err != nil {
				return fmt.Errorf("failed to get cdc metadata on node %s: %w", name, err)
			}

			if !slices.Contains(tables, m.QualifiedTableName) {
				tables = append(tables, m.QualifiedTableName)
			}

			err = queries.UpdateCDCMetadata(m.Ctx, tx, publicationName, slotName, startLSN, tables)
			if err != nil {
				return fmt.Errorf("failed to update cdc metadata on node %s: %w", name, err)
			}
			logger.Info("Updated CDC metadata for table %s on node %s", m.QualifiedTableName, name)

			logger.Info("Creating Merkle Tree objects on %s...", name)
			err = m.createMtreeObjects(tx, maxRows, numBlocks, shape, validFrom[name])
			if err != nil {
				return fmt.Errorf("failed to create mtree objects on node %s: %w", name, err)
			}

			logger.Info("Inserting block ranges on %s...", name)
			err = m.insertBlockRanges(tx, m.nodeCastTypes(name), blockRanges)
			if err != nil {
				return fmt.Errorf("failed to insert block ranges on node %s: %w", name, err)
			}

			byPosition := make(map[int64][]byte, len(blockRanges))
			for i, br := range blockRanges {
				byPosition[br.NodePosition] = leafHashes[name][i]
			}
			if err := queries.UpdateLeafHashesBatch(m.Ctx, tx, mtreeTableName, byPosition); err != nil {
				return fmt.Errorf("failed to update leaf hashes on node %s: %w", name, err)
			}

			logger.Info("Building parent nodes on %s...", name)
			err = m.buildParentNodes(tx)
			if err != nil {
				return fmt.Errorf("failed to build parent nodes on node %s: %w", name, err)
			}

			if err := m.createLeafIndex(tx, mtreeTableName); err != nil {
				return fmt.Errorf("failed to create the leaf index on node %s: %w", name, err)
			}

			logger.Info("Merkle tree built successfully on %s", name)
			if err := tx.Commit(m.Ctx); err != nil {
				return fmt.Errorf("failed to commit transaction on node %s: %w", name, err)
			}
			return nil
		}(); err != nil {
			return err
		}
	}

	resultCtx["max_rows"] = maxRows
	resultCtx["num_blocks"] = numBlocks
	resultCtx["block_ranges_provided"] = len(blockRanges) > 0

	return nil
}

// checkHashVersion reads the hash version of the stored tree on one node and
// returns hashVersionError for it. Unless allowOtherBasis is true, a tree
// whose leaves were hashed in another basis encoding is an error too: its
// leaves cannot be compared with the leaves of the other nodes.
func (m *MerkleTreeTask) checkHashVersion(db queries.DBQuerier, nodeName any, allowOtherBasis bool) error {
	version, err := queries.GetHashVersion(m.Ctx, db, m.Schema, m.Table)
	if err != nil {
		return fmt.Errorf("error getting hash version on node %s: %w", nodeName, err)
	}
	if err := m.hashVersionError(version, nodeName); err != nil {
		return err
	}
	if allowOtherBasis {
		return nil
	}
	enc, err := queries.GetHashEncoding(m.Ctx, db, m.Schema, m.Table)
	if err != nil {
		return fmt.Errorf("error getting hash encoding on node %s: %w", nodeName, err)
	}
	if enc != m.hashBasis {
		return fmt.Errorf("the Merkle tree of %s.%s on node %s was hashed in the basis encoding %q, but the nodes now need %q; "+
			"run 'mtree update' first to recompute all its leaves",
			m.Schema, m.Table, nodeName, enc, m.hashBasis)
	}
	return nil
}

// hashVersionError checks the hash version of the stored tree on a node
// before ACE reads or writes it. ACE uses only a tree of its own version.
//
// A version newer than queries.CurrentHashVersion means that a newer ACE
// wrote the tree. This build cannot compute its hashes, and if it recomputed
// the dirty leaves with its own algorithm, the tree would hold hashes of two
// algorithms under the newer version number. Nothing would then make the
// newer ACE recompute them. To use an older ACE after a newer one, rebuild
// the tree with "mtree build" of the older ACE: a build writes every leaf and
// the version again.
//
// An older version means that an earlier release built the tree. ACE does
// not upgrade such a tree. Its leaf hashes could be computed again, but its
// leaf bounds, their order and the objects around the tree table follow the
// rules of that release, and code relies on the rules of this one. The tree
// must be built again.
func (m *MerkleTreeTask) hashVersionError(version int, nodeName any) error {
	switch {
	case version > queries.CurrentHashVersion:
		return fmt.Errorf("the Merkle tree of %s.%s on node %s has hash version %d, but this ACE supports versions up to %d; "+
			"use a newer ACE, or rebuild the tree with 'mtree build'",
			m.Schema, m.Table, nodeName, version, queries.CurrentHashVersion)
	case version < queries.CurrentHashVersion:
		return fmt.Errorf("the Merkle tree of %s.%s on node %s has hash version %d, but this ACE uses version %d "+
			"and does not upgrade a tree of an earlier release; rebuild the tree with 'mtree build'",
			m.Schema, m.Table, nodeName, version, queries.CurrentHashVersion)
	}
	return nil
}

// UpdateMtree updates the tree of every node: it applies the changes that CDC
// recorded, splits and merges leaves, and hashes the dirty leaves and their
// parents again.
func (m *MerkleTreeTask) UpdateMtree(skipAllChecks bool) (err error) { //nolint:gocyclo // orchestrates per-node CDC drain + tree rehash/rebalance; cyclomatic complexity is inherent to the staged flow
	resultCtx := map[string]any{
		"rebalance":       m.Rebalance,
		"skip_all_checks": skipAllChecks,
	}

	if !skipAllChecks {
		if err = m.RunChecks(true); err != nil {
			return err
		}
	}
	// A task can run more than once; the nodes of an earlier run do not
	// count.
	m.CDCSkippedNodes = nil

	var (
		recorder *taskstore.Recorder
		start    time.Time
	)
	if m.Mode == "update" || m.Mode == "" {
		initialCtx := map[string]any{
			"rebalance":       m.Rebalance,
			"skip_all_checks": skipAllChecks,
			"max_cpu_ratio":   m.MaxCpuRatio,
			"max_connections": m.MaxConnections,
		}
		recorder, start = m.startLifecycle(taskstore.TaskTypeMtreeUpdate, initialCtx)
		defer func() {
			m.finishLifecycle(recorder, start, err, resultCtx)
		}()
	}

	// The pools are opened once, when the table is taken, and stay open
	// until the end. Inside mtree table-diff the diff has taken the table
	// already, and the update uses its pools.
	release, err := m.holdFor(cmdUpdate)
	if err != nil {
		return err
	}
	defer release()

	// Pre-flight: read the tree's block size from metadata before any CDC
	// work. Block size is fixed at build time, so reading it first is safe —
	// and it doubles as an existence check: a table whose tree was never
	// built fails fast here with an actionable message instead of after a
	// full replication-stream drain.
	var blockSize int
	var foundBlockSize bool
	// The shape of the table now, for the nodes where the non-key columns
	// changed or the table was rewritten since the shape was recorded. It
	// is recorded when all leaves are hashed again; if the table changes
	// once more meanwhile, the next run sees it, also when the change is
	// undone: the table is then stored in another file.
	columnsChangedOn := make(map[string]queries.TableShape)
	for _, nodeInfo := range m.ClusterNodes {
		conn, err := m.heldConn(fmt.Sprint(nodeInfo["Name"]))
		if err != nil {
			return err
		}

		// ACE does not use a schema that mtree init did not create, and does
		// not upgrade a metadata table of an earlier release. The checks
		// only read the catalog, so a refused node is not changed.
		if _, err := m.checkAceSchema(conn, nodeInfo["Name"]); err != nil {
			return err
		}
		if err := queries.CheckMetadataTable(m.Ctx, conn); err != nil {
			if isMissingTreeErr(err) {
				return m.missingTreeError(nodeInfo["Name"], err)
			}
			return fmt.Errorf("node %s: %w", nodeInfo["Name"], err)
		}

		blockSize, err = queries.GetBlockSizeFromMetadata(m.Ctx, conn, m.Schema, m.Table)
		if err != nil {
			if isMissingTreeErr(err) {
				return m.missingTreeError(nodeInfo["Name"], err)
			}
			return fmt.Errorf("error getting block size from metadata on node %s: %w", nodeInfo["Name"], err)
		}

		// Refuse a tree of another version before any CDC work and before
		// any node is changed. A tree of another basis encoding is computed
		// again below.
		if err := m.checkHashVersion(conn, nodeInfo["Name"], true /* allowOtherBasis */); err != nil {
			return err
		}
		// Refuse a tree that no longer fits the table before any CDC work.
		// A change of the key marks the tree as not valid, so it goes before
		// the check of the bound columns, which a new key order fails too. A
		// change of the non-key columns or a rewrite of the table only makes
		// the leaf hashes stale; they are all computed again below.
		//
		// The check sees the table as it was when its own transaction
		// started, before the drain. It does not guard the rest of this
		// run: after a change of the key at a later moment, this run can
		// count changes for wrong leaves and compare stale trees. Only the
		// next run sees the change and marks the tree as not valid.
		nodeName := fmt.Sprint(nodeInfo["Name"])
		cur, columnsChanged, err := m.checkTreeShape(conn, nodeName)
		if err != nil {
			return err
		}
		if columnsChanged {
			columnsChangedOn[nodeName] = cur
		}
		if err := m.checkBoundTypes(conn, nodeInfo["Name"]); err != nil {
			return err
		}

		foundBlockSize = true
	}

	if !foundBlockSize {
		return fmt.Errorf("could not determine block size from any node")
	}
	m.BlockSize = blockSize

	if !m.NoCDC {
		cdcCfg := config.Get().MTree.CDC
		// Wall-clock budget for the whole CDC catch-up (all nodes drained
		// concurrently). Generous by default: a timeout now means "re-run or raise"
		// (progress is durable), not "rebuild", so we favour absorbing large
		// backlogs and busy-server slowdowns over failing fast. A per-invocation
		// --cdc-timeout flag (m.CDCTimeoutSec) overrides this, then config.
		timeout := 300 * time.Second
		if m.CDCTimeoutSec > 0 {
			timeout = time.Duration(m.CDCTimeoutSec) * time.Second
		} else if cdcCfg.CDCProcessingTimeout > 0 {
			timeout = time.Duration(cdcCfg.CDCProcessingTimeout) * time.Second
		}

		// Drain each node's CDC stream concurrently. Each UpdateFromCDC targets
		// a distinct node over its own connection and writes only that node's
		// CDC metadata, so the calls are independent. Draining sequentially
		// made every mtree update/diff pay the per-node drain latency once per
		// node; running them together collapses that to roughly a single
		// drain's wall-clock. Errors are collected per node and the first
		// (in node order) is returned, preserving the prior semantics.
		var wg sync.WaitGroup
		cdcErrs := make([]error, len(m.ClusterNodes))
		skipped := make([]string, len(m.ClusterNodes))

		// The drain of a node changes the trees of every table that CDC
		// tracks there, so it takes these tables for the time of the drain.
		// If another command holds one of them, the drain of that node is
		// skipped, as for a busy slot.
		var drainReleases []func()
		releaseDrain := func() {
			for _, r := range drainReleases {
				r()
			}
			drainReleases = nil
		}
		defer releaseDrain()
		for i, nodeInfo := range m.ClusterNodes {
			name := fmt.Sprint(nodeInfo["Name"])
			if m.underListen(name) {
				// mtree listen reads the slot of the node and keeps its
				// trees; the command works on the tree that it keeps.
				skipped[i] = name
				continue
			}
			release, err := m.holdTrackedForDrain(name)
			if errors.Is(err, utils.ErrTableBusy) {
				logger.Warn("node %s: skipping the CDC drain and comparing against the already-maintained tree (best-effort), "+
					"because the drain changes the trees of all tracked tables and %v", name, err)
				skipped[i] = name
				continue
			}
			if err != nil {
				return err
			}
			drainReleases = append(drainReleases, release)
		}

		// The time budget of the drains starts after the checks of the
		// claims, so that the checks do not use it up.
		baseCtx := m.Ctx
		if baseCtx == nil {
			baseCtx = context.Background()
		}
		ctx, cancel := context.WithTimeout(baseCtx, timeout)
		defer cancel()

		for i, nodeInfo := range m.ClusterNodes {
			if skipped[i] != "" {
				continue
			}
			wg.Add(1)
			go func(i int, nodeInfo map[string]any) {
				defer wg.Done()
				if err := cdc.UpdateFromCDC(ctx, nodeInfo); err != nil {
					name := fmt.Sprintf("%v", nodeInfo["Name"])
					// The slot is held by another active consumer, for
					// example an 'mtree listen' of an earlier ACE. Skip
					// the CDC catch-up of this node (best effort) and
					// compare the tree as it is, rather than failing the
					// whole run.
					if errors.Is(err, cdc.ErrSlotBusy) {
						logger.Warn("node %s: replication slot is held by another consumer "+
							"(for example an 'mtree listen'); skipping this node's CDC drain and comparing "+
							"against the already-maintained tree (best-effort). Recent changes may be "+
							"omitted, so divergence can be under-reported. For a guaranteed-current "+
							"diff, ensure no 'mtree listen' or other mtree operation is holding the "+
							"slot, then re-run. (%v)", name, err)
						skipped[i] = name
						return
					}
					cdcErrs[i] = fmt.Errorf("CDC update failed for node %s: %w", name, err)
				}
			}(i, nodeInfo)
		}
		wg.Wait()
		releaseDrain()
		for _, e := range cdcErrs {
			if e != nil {
				return e
			}
		}
		var skippedNodes []string
		for _, n := range skipped {
			if n != "" {
				skippedNodes = append(skippedNodes, n)
			}
		}
		if len(skippedNodes) > 0 {
			resultCtx["cdc_skipped_nodes"] = skippedNodes
			m.CDCSkippedNodes = skippedNodes
		}
	}

	for _, nodeInfo := range m.ClusterNodes {
		fmt.Printf("\nUpdating Merkle tree on node: %s\n", nodeInfo["Name"])
		name := fmt.Sprint(nodeInfo["Name"])
		pool, err := m.heldPool(name)
		if err != nil {
			return err
		}
		conn, err := m.heldConn(name)
		if err != nil {
			return err
		}

		// The isolation level is set here and not taken from the server or
		// the role: under REPEATABLE READ or SERIALIZABLE the statements
		// after the lock of the tree keep a snapshot from before the lock
		// and miss the marks that CDC committed while the lock waited.
		tx, err := conn.BeginTx(m.Ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
		if err != nil {
			return err
		}
		defer tx.Rollback(m.Ctx)

		mtreeTableIdentifier := pgx.Identifier{m.aceSchema(), fmt.Sprintf("ace_mtree_%s_%s", m.Schema, m.Table)}
		mtreeTableName := mtreeTableIdentifier.Sanitize()

		// Checked again inside the transaction, because another ACE could
		// have rebuilt the tree after the pre-flight check.
		hashVersion, err := queries.GetHashVersion(m.Ctx, tx, m.Schema, m.Table)
		if err != nil {
			if isMissingTreeErr(err) {
				return m.missingTreeError(nodeInfo["Name"], err)
			}
			return fmt.Errorf("error getting hash version on node %s: %w", nodeInfo["Name"], err)
		}
		if err := m.hashVersionError(hashVersion, nodeInfo["Name"]); err != nil {
			return err
		}
		// The lock waits for the apply transactions of CDC that hold the
		// tree, and makes the next ones wait until the commit. So each next
		// statement, and each hash worker started after it, sees all marks
		// that CDC committed, and CDC marks a later change only after this
		// transaction has stored its hashes.
		if err := queries.LockTree(m.Ctx, tx, mtreeTableName); err != nil {
			return fmt.Errorf("node %s: %w", nodeInfo["Name"], err)
		}
		hashEncoding, err := queries.GetHashEncoding(m.Ctx, tx, m.Schema, m.Table)
		if err != nil {
			return fmt.Errorf("error getting hash encoding on node %s: %w", nodeInfo["Name"], err)
		}
		basisChanged := false
		newShape, columnsChanged := columnsChangedOn[fmt.Sprint(nodeInfo["Name"])]
		// commitNode commits the work on this node. After a change of the
		// basis encoding it first writes the new basis: every leaf was
		// marked dirty, and a leaf stops being dirty only when its hash is
		// computed again, so no leaf of another basis encoding is left.
		// After a change of the columns or a rewrite it writes the new shape
		// for the same reason.
		commitNode := func() error {
			if basisChanged {
				if err := queries.UpdateHashVersion(m.Ctx, tx, m.Schema, m.Table, queries.CurrentHashVersion, m.hashBasis); err != nil {
					return fmt.Errorf("error updating hash version on node %s: %w", nodeInfo["Name"], err)
				}
			}
			if columnsChanged {
				if err := queries.UpdateTreeShape(m.Ctx, tx, m.Schema, m.Table, newShape); err != nil {
					return fmt.Errorf("error writing the table shape on node %s: %w", nodeInfo["Name"], err)
				}
			}
			if err := tx.Commit(m.Ctx); err != nil {
				return fmt.Errorf("error committing transaction on node %s: %w", nodeInfo["Name"], err)
			}
			return nil
		}
		if hashEncoding != m.hashBasis {
			marked, err := queries.MarkAllLeavesDirty(m.Ctx, tx, mtreeTableName)
			if err != nil {
				return fmt.Errorf("error marking all leaves dirty for a new basis encoding on node %s: %w", nodeInfo["Name"], err)
			}
			fmt.Printf("Basis encoding of the hashes changed (%q -> %q): marked %d blocks for recomputation on %s\n",
				hashEncoding, m.hashBasis, marked, nodeInfo["Name"])
			basisChanged = true
		}
		if columnsChanged {
			marked, err := queries.MarkAllLeavesDirty(m.Ctx, tx, mtreeTableName)
			if err != nil {
				return fmt.Errorf("error marking all leaves dirty after a change or a rewrite of the table on node %s: %w", nodeInfo["Name"], err)
			}
			fmt.Printf("The columns of %s changed or the table was rewritten on %s: marked %d blocks for recomputation\n",
				m.QualifiedTableName, nodeInfo["Name"], marked)
		}

		blocksToUpdate, err := queries.GetDirtyAndNewBlocks(m.Ctx, tx, mtreeTableName, m.SimplePrimaryKey, m.Key)
		if err != nil {
			return fmt.Errorf("error getting dirty blocks on node %s: %w", nodeInfo["Name"], err)
		}

		if len(blocksToUpdate) == 0 {
			// After a change of the basis encoding this means the tree
			// has no leaves; the basis is still written.
			fmt.Printf("No updates needed for %s\n", nodeInfo["Name"])
			if err := commitNode(); err != nil {
				return err
			}
			continue
		}

		splitThreshold := m.BlockSize / 2
		var blockPositionsToSplit []int64
		for _, b := range blocksToUpdate {
			blockPositionsToSplit = append(blockPositionsToSplit, b.NodePosition)
		}

		blocksToSplit, err := queries.FindBlocksToSplit(m.Ctx, tx, mtreeTableName, splitThreshold, blockPositionsToSplit, m.SimplePrimaryKey, m.Key)
		if err != nil {
			return fmt.Errorf("query to find blocks to split for '%s' failed: %w", mtreeTableName, err)
		}

		if len(blocksToSplit) > 0 {
			fmt.Printf("Found %d blocks that may need splitting\n", len(blocksToSplit))
			if err := m.splitLeaves(tx, mtreeTableName, m.nodeCastTypes(fmt.Sprint(nodeInfo["Name"])), blocksToSplit); err != nil {
				return err
			}
		}

		// We must re-sequence after splitting, because splits add blocks at the end,
		// breaking the node_position sequence required by merge logic.
		if len(blocksToSplit) > 0 {
			if err := queries.UpdateAllLeafNodePositionsToTemp(m.Ctx, tx, mtreeTableName, TempOffset); err != nil {
				return fmt.Errorf("failed to move leaf nodes to temporary positions after split: %w", err)
			}
			if err := queries.ResetPositionsByStartFromTemp(m.Ctx, tx, mtreeTableName, TempOffset); err != nil {
				return fmt.Errorf("failed to reset positions after split: %w", err)
			}
		}

		if m.Rebalance {
			if _, err := m.performMerges(tx, m.nodeCastTypes(fmt.Sprint(nodeInfo["Name"]))); err != nil {
				return err
			}
		}

		blocksToUpdate, err = queries.GetDirtyAndNewBlocks(m.Ctx, tx, mtreeTableName, m.SimplePrimaryKey, m.Key)
		if err != nil {
			return err
		}

		if len(blocksToUpdate) == 0 {
			fmt.Printf("No updates needed for %s after rebalancing\n", nodeInfo["Name"])
			if err := commitNode(); err != nil {
				return err
			}
			continue
		}
		fmt.Printf("Found %d blocks to update\n", len(blocksToUpdate))

		var affectedPositions []int64
		for _, block := range blocksToUpdate {
			affectedPositions = append(affectedPositions, block.NodePosition)
		}

		if len(affectedPositions) > 0 {
			numWorkers := m.workerCount("Recomputing leaf hashes")

			if err := m.computeLeafHashes(pool, tx, fmt.Sprint(nodeInfo["Name"]), blocksToUpdate, numWorkers, "Recomputing leaf hashes:"); err != nil {
				return fmt.Errorf("failed to recompute leaf hashes: %w", err)
			}

			fmt.Println("Rebuilding parent nodes")
			if err := m.buildParentNodes(tx); err != nil {
				return err
			}

			fmt.Println("Clearing dirty flags for affected blocks")
			err = queries.ClearDirtyFlags(m.Ctx, tx, mtreeTableName, affectedPositions)
			if err != nil {
				return err
			}
		}

		if err := commitNode(); err != nil {
			return err
		}
		fmt.Printf("Successfully updated %d blocks on %s\n", len(affectedPositions), nodeInfo["Name"])
	}

	resultCtx["block_size"] = blockSize
	resultCtx["nodes_processed"] = len(m.ClusterNodes)

	return nil
}

// splitLeaves cuts the leaves of blocksToSplit in the tree table mtreeTable.
// A new bound can be too large for an entry of the leaf index, as at build.
// The split then runs again without the index: the tree keeps the bound and
// loses the index, and CDC finds the leaf of a key by a scan of the leaves.
func (m *MerkleTreeTask) splitLeaves(tx pgx.Tx, mtreeTable string, castTypes map[string]string, blocksToSplit []types.BlockRange) error {
	sp, err := tx.Begin(m.Ctx)
	if err != nil {
		return fmt.Errorf("failed to begin a savepoint: %w", err)
	}
	_, err = m.splitBlocks(sp, castTypes, blocksToSplit)
	if err == nil {
		return sp.Commit(m.Ctx)
	}
	if rbErr := sp.Rollback(m.Ctx); rbErr != nil {
		return errors.Join(err, rbErr)
	}
	if !queries.IsIndexEntryTooLarge(err) {
		return err
	}
	// Update and diff run no other DDL, so only this transaction turns off
	// Spock DDL replication.
	if ddlErr := auth.TurnOffSpockDDL(m.Ctx, tx, true); ddlErr != nil {
		return errors.Join(err, ddlErr)
	}
	dropped, dropErr := queries.DropMtreeLeafIndex(m.Ctx, tx, mtreeTable)
	if dropErr != nil {
		return errors.Join(err, dropErr)
	}
	if !dropped {
		return err
	}
	logger.Info("Merkle tree %s loses its leaf index because a new bound is too large for it, so CDC on this tree reads all leaves to find the leaf of a key: %v", mtreeTable, err)
	_, err = m.splitBlocks(tx, castTypes, blocksToSplit)
	return err
}

// splitBlocks cuts each leaf of blocksToSplit that holds more than the block
// size into leaves of the block size. castTypes are the cast types of the
// node of tx.
func (m *MerkleTreeTask) splitBlocks(tx pgx.Tx, castTypes map[string]string, blocksToSplit []types.BlockRange) ([]int64, error) {
	mtreeTableIdentifier := pgx.Identifier{m.aceSchema(), fmt.Sprintf("ace_mtree_%s_%s", m.Schema, m.Table)}
	mtreeTableName := mtreeTableIdentifier.Sanitize()
	var modifiedPositions []int64

	if err := queries.DeleteParentNodes(m.Ctx, tx, mtreeTableName); err != nil {
		return nil, fmt.Errorf("failed to delete parent nodes: %w", err)
	}

	for _, blk := range blocksToSplit {
		pos := blk.NodePosition
		start := []string(blk.RangeStart)
		end := []string(blk.RangeEnd)
		originallyUnbounded := end == nil

		if originallyUnbounded {
			maxKey, err := queries.GetMaxKey(m.Ctx, tx, m.Schema, m.Table, m.Key, castTypes, start)
			if err != nil {
				return nil, fmt.Errorf("failed to get the largest key of block %d: %w", pos, err)
			}
			if maxKey != nil {
				end = maxKey
			}
		}

		// The stored range_end of a leaf is the first key of the next leaf
		// and is not in this leaf. The largest key found for an open leaf is
		// in it.
		r := queries.KeyRange{Lower: start, Upper: end, UpperClosed: originallyUnbounded}
		count, err := queries.GetBlockRowCount(m.Ctx, tx, m.Schema, m.Table, m.Key, castTypes, r)
		if err != nil {
			return nil, fmt.Errorf("failed to get block row count for block %d: %w", pos, err)
		}

		if count <= int64(m.BlockSize) {
			continue
		}

		splitPoints, err := queries.GetBulkSplitPoints(m.Ctx, tx, m.Schema, m.Table, m.Key, castTypes, r, m.BlockSize)
		if err != nil {
			return nil, fmt.Errorf("failed to get bulk split points for block %d: %w", pos, err)
		}

		if len(splitPoints) > 0 {
			lastSplitPoint := splitPoints[len(splitPoints)-1]
			sliver := r
			sliver.Lower = lastSplitPoint
			sliverCount, err := queries.GetBlockRowCount(m.Ctx, tx, m.Schema, m.Table, m.Key, castTypes, sliver)
			if err != nil {
				return nil, fmt.Errorf("failed to get row count for sliver block: %w", err)
			}

			if sliverCount < int64(float64(m.BlockSize)*0.25) && !originallyUnbounded {
				splitPoints = splitPoints[:len(splitPoints)-1]
			}
		}

		if len(splitPoints) == 0 {
			continue
		}

		// The first block has no lower bound, so it can hold keys below its
		// stored range_start, and some split points can be below it too. The
		// leaves are numbered again by range_start after the split, so the
		// first block must keep the smallest range_start: set it to the
		// smallest key of the table.
		if pos == queries.FirstBlockPosition {
			if err := m.setFirstBlockStartToMin(tx, mtreeTableName, castTypes); err != nil {
				return nil, err
			}
		}

		for _, sp := range splitPoints {
			if err := queries.UpdateBlockRangeEnd(m.Ctx, tx, mtreeTableName, m.Key, castTypes, sp, pos); err != nil {
				return nil, err
			}

			newPos, err := queries.GetMaxNodePosition(m.Ctx, tx, mtreeTableName)
			if err != nil {
				return nil, err
			}
			if err := queries.InsertBlockRange(m.Ctx, tx, mtreeTableName, m.Key, castTypes, newPos, sp, nil); err != nil {
				return nil, err
			}
			modifiedPositions = append(modifiedPositions, newPos)
			pos = newPos
		}

		last := end
		if originallyUnbounded {
			last = nil
		}
		if err := queries.UpdateBlockRangeEnd(m.Ctx, tx, mtreeTableName, m.Key, castTypes, last, pos); err != nil {
			return nil, err
		}
		modifiedPositions = append(modifiedPositions, pos)
	}

	return modifiedPositions, nil
}

// setFirstBlockStartToMin sets the stored range_start of the first block to
// the smallest key of the table. It does nothing if the table is empty.
func (m *MerkleTreeTask) setFirstBlockStartToMin(tx pgx.Tx, mtreeTableName string, castTypes map[string]string) error {
	minKey, err := queries.GetMinKey(m.Ctx, tx, m.Schema, m.Table, m.Key)
	if err != nil {
		return err
	}
	if minKey == nil {
		return nil
	}
	return queries.UpdateBlockRangeStart(m.Ctx, tx, mtreeTableName, m.Key, castTypes, minKey, queries.FirstBlockPosition)
}

// performMerges merges small leaves until no pass merges more, and returns
// the positions of the changed leaves. castTypes are the cast types of the
// node of tx.
func (m *MerkleTreeTask) performMerges(tx pgx.Tx, castTypes map[string]string) ([]int64, error) {
	var allModifiedPositions []int64
	mtreeTableIdentifier := pgx.Identifier{m.aceSchema(), fmt.Sprintf("ace_mtree_%s_%s", m.Schema, m.Table)}
	mtreeTableName := mtreeTableIdentifier.Sanitize()

	for {
		blocksToMerge, err := queries.FindBlocksToMerge(m.Ctx, tx, mtreeTableName, m.keyTypeName(), m.SimplePrimaryKey, m.Schema, m.Table, m.Key, 0.25, []int64{})
		if err != nil {
			return nil, fmt.Errorf("query to find blocks to merge for '%s' failed: %w", mtreeTableName, err)
		}

		if len(blocksToMerge) == 0 {
			break
		}
		fmt.Printf("Found %d blocks that may need merging\n", len(blocksToMerge))

		modified, err := m.mergeBlocks(tx, castTypes, blocksToMerge)
		if err != nil {
			return nil, err
		}

		if len(modified) == 0 {
			// No useful merges could be made in this pass, so we're done.
			break
		}
		allModifiedPositions = append(allModifiedPositions, modified...)

		// Reset positions after each pass to ensure pos+1 logic works correctly in the next iteration.
		// Use a temporary offset to avoid unique key violations during re-sequencing.
		if err := queries.UpdateAllLeafNodePositionsToTemp(m.Ctx, tx, mtreeTableName, TempOffset); err != nil {
			return nil, fmt.Errorf("failed to move leaf nodes to temporary positions: %w", err)
		}

		if err := queries.ResetPositionsByStartFromTemp(m.Ctx, tx, mtreeTableName, TempOffset); err != nil {
			return nil, fmt.Errorf("failed to reset positions after merges: %w", err)
		}
	}

	return allModifiedPositions, nil
}

func getNodePairs(nodes []map[string]any) [][2]map[string]any {
	var pairs [][2]map[string]any
	for i := 0; i < len(nodes); i++ {
		for j := i + 1; j < len(nodes); j++ {
			pairs = append(pairs, [2]map[string]any{nodes[i], nodes[j]})
		}
	}
	return pairs
}

// DiffMtree updates the trees, compares the trees of every node pair and the
// rows of the leaves that differ, and writes the diff result. With NoCDC the
// update does not read the changes that CDC recorded.
func (m *MerkleTreeTask) DiffMtree() (err error) {
	initialCtx := map[string]any{
		"output":          m.Output,
		"batch_size":      m.BatchSize,
		"max_cpu_ratio":   m.MaxCpuRatio,
		"max_connections": m.MaxConnections,
	}
	resultCtx := map[string]any{}
	recorder, start := m.startLifecycle(taskstore.TaskTypeMtreeDiff, initialCtx)
	defer func() {
		resultCtx["diff_summary"] = m.DiffResult.Summary
		m.finishLifecycle(recorder, start, err, resultCtx)
	}()

	// Reject a negative cap up front so a bad value can't silently disable the
	// row bound (mirrors table_diff's validation).
	if m.MaxDiffRows < 0 {
		return fmt.Errorf("max_diff_rows must be >= 0, got %d", m.MaxDiffRows)
	}
	if m.Output, err = utils.NormalizeDiffOutput(m.Output); err != nil {
		return err
	}
	if m.MaxHTMLRows < 0 {
		return fmt.Errorf("max_html_rows must be >= 0, got %d", m.MaxHTMLRows)
	}
	if cfg := config.Get(); cfg != nil && cfg.MTree.Diff.MaxHTMLRows < 0 {
		return fmt.Errorf("mtree.diff.max_html_rows in the config must be >= 0, got %d", cfg.MTree.Diff.MaxHTMLRows)
	}
	if m.MaxHTMLValueLength < 0 {
		return fmt.Errorf("max_html_value_length must be >= 0, got %d", m.MaxHTMLValueLength)
	}
	if cfg := config.Get(); cfg != nil && cfg.MTree.Diff.MaxHTMLValueLength < 0 {
		return fmt.Errorf("mtree.diff.max_html_value_length in the config must be >= 0, got %d", cfg.MTree.Diff.MaxHTMLValueLength)
	}

	// The diff takes the table before the update, so that both run under
	// one hold and on the same pools.
	release, err := m.holdFor(cmdDiff)
	if err != nil {
		return err
	}
	defer release()

	if err = m.UpdateMtree(true); err != nil {
		// A missing tree already carries a complete, actionable message;
		// prefixing it with update-failure context only buries the fix.
		if errors.Is(err, ErrMtreeNotFound) || errors.Is(err, ErrMtreeInvalid) {
			return err
		}
		return fmt.Errorf("failed to update merkle tree before diff: %w", err)
	}
	if len(m.CDCSkippedNodes) > 0 {
		resultCtx["cdc_skipped_nodes"] = m.CDCSkippedNodes
	}
	if err := m.loadNodeOriginNames(); err != nil {
		logger.Warn("mtree diff: unable to load node origin names; using raw node_origin values: %v", err)
	}
	nodePairs := getNodePairs(m.ClusterNodes)
	mtreeTableIdentifier := pgx.Identifier{m.aceSchema(), fmt.Sprintf("ace_mtree_%s_%s", m.Schema, m.Table)}
	mtreeTableName := mtreeTableIdentifier.Sanitize()

	// One pool per node for the whole diff, opened when the table was
	// taken. The traversal, the compare workers, and the stale-block refresh
	// all draw from it, so the connections ACE holds on a node never exceed
	// this pool's size. The connection that holds the table runs the
	// transaction of the refresh. CompareRanges logs the worker count when it
	// starts, so only the pool size is reported here.
	if opts, err := m.poolOptions(cmdDiff); err == nil {
		logger.Info("Using a pool of %d connection(s) per node", opts.PoolSize)
	}
	pools := make(map[string]*pgxpool.Pool, len(m.ClusterNodes))
	for _, nodeInfo := range m.ClusterNodes {
		pool, err := m.heldPool(nodeInfo["Name"].(string))
		if err != nil {
			return err
		}
		pools[nodeInfo["Name"].(string)] = pool
	}

	// pairDiffWork collects, per node pair, the pkey ranges to row-compare plus
	// the mismatched leaf positions and the nodes' pools, so blocks that turn
	// out to hold no row differences (stale hashes) can be refreshed afterwards.
	type pairDiffWork struct {
		node1     map[string]any
		node2     map[string]any
		batches   []queries.KeyRange
		positions []int64
		pool1     *pgxpool.Pool
		pool2     *pgxpool.Pool
	}
	allNodePairBatches := make(map[string]*pairDiffWork)

	m.StartTime = time.Now()
	// Resolve the differing-row cap from the mtree config when the caller left
	// it unset, mirroring how every other mtree tunable is sourced from the
	// mtree section. Without a bound a heavily diverged table collects every
	// differing row in memory and OOMs the process.
	if m.MaxDiffRows == 0 {
		if cfg := config.Get(); cfg != nil && cfg.MTree.Diff.MaxDiffRows > 0 {
			m.MaxDiffRows = cfg.MTree.Diff.MaxDiffRows
		}
	}
	if m.MaxHTMLRows == 0 {
		if cfg := config.Get(); cfg != nil && cfg.MTree.Diff.MaxHTMLRows > 0 {
			m.MaxHTMLRows = cfg.MTree.Diff.MaxHTMLRows
		}
	}
	if m.MaxHTMLValueLength == 0 {
		if cfg := config.Get(); cfg != nil && cfg.MTree.Diff.MaxHTMLValueLength > 0 {
			m.MaxHTMLValueLength = cfg.MTree.Diff.MaxHTMLValueLength
		}
	}
	m.diffRows.Store(0)
	m.diffLimitHit.Store(false)
	m.rangesSkipped.Store(false)
	m.compareErr = nil
	m.DiffResultDir = ""
	m.DiffFilePath = ""
	m.DiffResult = types.DiffOutput{
		FormatVersion: types.DiffFormatVersion,
		Summary: types.DiffSummary{
			Schema:          m.Schema,
			Table:           m.Table,
			Nodes:           m.NodeList,
			MaxDiffRows:     m.MaxDiffRows,
			StartTime:       time.Now().Format(time.RFC3339),
			DiffRowsCount:   make(map[string]int),
			CDCSkippedNodes: m.CDCSkippedNodes,
			// The rows that the diff reads, so that a rerun reads the same.
			EffectiveFilter: queries.CommitTimestampFilter(m.untilTime),
			Until:           strings.TrimSpace(m.Until),
		},
	}
	// The differing rows go to disk as soon as they are found. A diff that
	// fails or stops leaves nothing behind.
	m.result = utils.NewDiffResultWriter(m.Schema, m.Table, m.Key)
	defer func() {
		if err != nil {
			m.result.Abort()
		}
	}()

	for _, pair := range nodePairs {
		node1 := pair[0]
		node2 := pair[1]
		logger.Info("Comparing merkle trees between %s and %s", node1["Name"], node2["Name"])

		pool1 := pools[node1["Name"].(string)]
		pool2 := pools[node2["Name"].(string)]

		root1, err := queries.GetRootNode(m.Ctx, pool1, mtreeTableName)
		if err != nil {
			return fmt.Errorf("failed to get root node on %s: %w", node1["Name"], err)
		}

		root2, err := queries.GetRootNode(m.Ctx, pool2, mtreeTableName)
		if err != nil {
			return fmt.Errorf("failed to get root node on %s: %w", node2["Name"], err)
		}

		if root1 == nil || root2 == nil {
			logger.Warn("Merkle tree not found on one or both nodes for table %s.%s", m.Schema, m.Table)
			continue
		}

		if bytes.Equal(root1.NodeHash, root2.NodeHash) {
			logger.Info("Merkle trees are identical")
			continue
		}

		logger.Info("Trees differ - traversing to find mismatched leaf nodes...")

		rootLevel, err := queries.GetMaxNodeLevel(m.Ctx, pool1, mtreeTableName)
		if err != nil {
			return fmt.Errorf("failed to get max node level on %s: %w", node1["Name"], err)
		}

		mismatchedLeaves, err := m.findMismatchedLeaves(pool1, pool2, rootLevel, root1.NodePosition)
		if err != nil {
			return fmt.Errorf("failed to find mismatched leaves: %w", err)
		}

		if len(mismatchedLeaves) == 0 {
			logger.Info("No mismatched leaf nodes found")
			continue
		}
		positions := make([]int64, 0, len(mismatchedLeaves))
		for pos := range mismatchedLeaves {
			positions = append(positions, pos)
		}

		batches, err := m.getPkeyBatches(pool1, pool2, node1["Name"].(string), positions)
		if err != nil {
			return fmt.Errorf("failed to get pkey batches: %w", err)
		}
		logger.Info("Found %d mismatched blocks", len(batches))
		nodePairKey := fmt.Sprintf("%s/%s", node1["Name"], node2["Name"])
		entry, exists := allNodePairBatches[nodePairKey]
		if !exists {
			entry = &pairDiffWork{node1: node1, node2: node2, pool1: pool1, pool2: pool2}
			allNodePairBatches[nodePairKey] = entry
		}
		entry.batches = append(entry.batches, batches...)
		entry.positions = append(entry.positions, positions...)

	}

	// The pairs go in order of their names, so that two runs with the same
	// max_diff_rows compare the same pairs first.
	pairKeys := make([]string, 0, len(allNodePairBatches))
	for pairKey := range allNodePairBatches {
		pairKeys = append(pairKeys, pairKey)
	}
	sort.Strings(pairKeys)
	var workItems []CompareRangesWorkItem
	for _, pairKey := range pairKeys {
		entry := allNodePairBatches[pairKey]
		for i, b := range entry.batches {
			workItems = append(workItems, CompareRangesWorkItem{
				Node1: entry.node1,
				Node2: entry.node2,
				Range: b,
				Seq:   i,
			})
		}
	}

	if len(workItems) > 0 {
		m.CompareRanges(workItems, pools)
		if err := m.firstCompareErr(); err != nil {
			return fmt.Errorf("mtree table-diff of %s.%s failed: %w", m.Schema, m.Table, err)
		}
		if m.Ctx != nil && m.Ctx.Err() != nil {
			return m.Ctx.Err()
		}
		if m.diffLimitHit.Load() {
			m.DiffResult.Summary.DiffRowLimitReached = true
		}

		// Mismatched blocks whose row comparison found no differences had stale
		// tree hashes, not data divergence (typically rows applied by
		// replication that a past drain missed). Say so -- a bare "Found N
		// mismatched blocks" followed by "TABLES MATCH" reads as a
		// contradiction -- and rehash those leaves from live data so the
		// phantom mismatch does not recur on every subsequent diff. A zero diff
		// count only proves staleness when every work item for the pair was
		// actually compared and no row filter narrowed the comparison, so a
		// diff that stopped at max_diff_rows -- and any run under --until,
		// whose comparison deliberately excludes rows past the cutoff --
		// leaves the trees alone.
		for _, pairKey := range pairKeys {
			entry := allNodePairBatches[pairKey]
			if len(entry.positions) == 0 || m.DiffResult.Summary.DiffRowsCount[pairKey] > 0 {
				continue
			}
			if m.rangesSkipped.Load() || m.untilTime != nil {
				continue
			}
			logger.Info("The mismatched block(s) between %s and %s contained no row differences; "+
				"the tree hashes were stale. Refreshing them from live data",
				entry.node1["Name"], entry.node2["Name"])
			healed := true
			for _, side := range []struct {
				pool *pgxpool.Pool
				name any
			}{{entry.pool1, entry.node1["Name"]}, {entry.pool2, entry.node2["Name"]}} {
				if err := m.refreshStaleLeaves(side.pool, side.name, entry.positions); err != nil {
					healed = false
					logger.Warn("failed to refresh stale blocks on %s (the diff result is unaffected; "+
						"the mismatch may reappear on the next diff): %v", side.name, err)
				}
			}
			if healed {
				if m.DiffResult.Summary.StaleBlocksRefreshed == nil {
					m.DiffResult.Summary.StaleBlocksRefreshed = make(map[string]int)
				}
				m.DiffResult.Summary.StaleBlocksRefreshed[pairKey] = len(entry.positions)
				r1, err1 := queries.GetRootNode(m.Ctx, entry.pool1, mtreeTableName)
				r2, err2 := queries.GetRootNode(m.Ctx, entry.pool2, mtreeTableName)
				if err1 == nil && err2 == nil && r1 != nil && r2 != nil && !bytes.Equal(r1.NodeHash, r2.NodeHash) {
					logger.Warn("trees between %s and %s still differ after refreshing stale blocks; "+
						"their leaf ranges have likely diverged -- run 'ace mtree build' to realign them",
						entry.node1["Name"], entry.node2["Name"])
				}
			}
		}

		endTime := time.Now()
		m.DiffResult.Summary.EndTime = endTime.Format(time.RFC3339)
		m.DiffResult.Summary.TimeTaken = endTime.Sub(m.StartTime).String()
		m.DiffResult.Summary.PrimaryKey = m.Key
		if m.DiffResult.Summary.DiffRowLimitReached {
			logger.Warn("mtree table-diff stopped after reaching max_diff_rows=%d; additional differences may exist", m.MaxDiffRows)
		}

		paths, writeErr := m.result.Finish(m.Ctx, m.resultManifest(), utils.DiffReportOptions{
			Format:             m.Output,
			MaxHTMLRows:        m.MaxHTMLRows,
			MaxHTMLValueLength: m.MaxHTMLValueLength,
		})
		if paths.Dir != "" {
			m.DiffFilePath = paths.Dir
			m.DiffResultDir = paths.Dir
			resultCtx["diff_file"] = paths.Dir
			resultCtx["diff_result_dir"] = paths.Dir
		}
		if writeErr != nil {
			return writeErr
		}
	}

	resultCtx["mismatched_pairs"] = m.DiffResult.Summary.DiffPairs()

	if len(m.CDCSkippedNodes) > 0 {
		resultCtx["incomplete"] = true
		logger.Warn("diff completed in best-effort mode: the CDC drain was skipped for "+
			"node(s) %v because mtree listen held the table, another consumer held the replication slot, "+
			"or another mtree command held a tracked table. Recent changes on those node(s) may not be "+
			"reflected, so divergence can be under-reported. Re-run with no concurrent "+
			"'mtree listen' or other mtree operation holding the slot for a "+
			"guaranteed-current diff.", m.CDCSkippedNodes)
	}

	return nil
}

// resultManifest returns the description of the result of the diff. The
// result writer adds the pairs.
func (m *MerkleTreeTask) resultManifest() utils.DiffResultManifest {
	refTypes := m.refColTypes
	cols := make([]utils.DiffResultColumn, 0, len(m.Cols))
	for _, c := range m.Cols {
		cols = append(cols, utils.DiffResultColumn{Name: c, Type: refTypes[c]})
	}
	return utils.DiffResultManifest{
		HashVersion:  queries.CurrentHashVersion,
		HashEncoding: m.hashBasis,
		Schema:       m.Schema,
		Table:        m.Table,
		PrimaryKey:   m.Key,
		Columns:      cols,
		Nodes:        m.NodeList,
		Summary:      m.DiffResult.Summary,
	}
}

// refreshStaleLeaves rehashes exactly the given leaf blocks from live table
// data and rebuilds the parent chain, in one transaction on one node. Used
// when a diff resolves a leaf-hash mismatch as a false positive: the data
// matches, so only the stored hash is behind, and without a refresh the
// phantom mismatch would recur on every diff until a full rebuild. Other
// blocks that CDC marked dirty keep their dirty state and counters for the
// next update.
func (m *MerkleTreeTask) refreshStaleLeaves(pool *pgxpool.Pool, nodeName any, positions []int64) error { //nolint:gocyclo // linear mark->rehash->rebuild->clear pipeline; the count is per-step error returns, not branching logic
	mtreeTableIdentifier := pgx.Identifier{m.aceSchema(), fmt.Sprintf("ace_mtree_%s_%s", m.Schema, m.Table)}
	mtreeTableName := mtreeTableIdentifier.Sanitize()

	// The transaction runs on the connection that holds the table, so the
	// hash workers have the rest of the pool.
	conn, err := m.heldConn(fmt.Sprint(nodeName))
	if err != nil {
		return err
	}
	// The isolation level is set here and not taken from the server or the
	// role: under REPEATABLE READ or SERIALIZABLE the statements after the
	// lock of the tree keep a snapshot from before the lock and miss the
	// marks that CDC committed while the lock waited.
	tx, err := conn.BeginTx(m.Ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback(m.Ctx)

	// This rewrites some leaves and keeps the version, so the tree must
	// already have the current version.
	if err := m.checkHashVersion(tx, nodeName, false /* allowOtherBasis */); err != nil {
		return err
	}
	// The lock waits for the apply transactions of CDC that hold the tree,
	// and makes the next ones wait until the commit, so a mark that CDC
	// commits is not cleared by a hash that did not see its change.
	if err := queries.LockTree(m.Ctx, tx, mtreeTableName); err != nil {
		return fmt.Errorf("node %v: %w", nodeName, err)
	}
	if err := queries.MarkLeavesDirtyByPositions(m.Ctx, tx, mtreeTableName, positions); err != nil {
		return err
	}
	// Reuse the update pipeline: fetch the (now dirty) block ranges, rehash
	// them from the live table, rebuild parents and clear the flags, but
	// only for the requested positions. The dirty blocks also include blocks
	// that CDC marked before the lock; a rehash and clear of those would
	// zero their counters without the split check. Leaving them dirty hands
	// them to the next update, which owns that logic.
	blocks, err := queries.GetDirtyAndNewBlocks(m.Ctx, tx, mtreeTableName, m.SimplePrimaryKey, m.Key)
	if err != nil {
		return err
	}
	requested := make(map[int64]struct{}, len(positions))
	for _, p := range positions {
		requested[p] = struct{}{}
	}
	kept := blocks[:0]
	for _, b := range blocks {
		if _, ok := requested[b.NodePosition]; ok {
			kept = append(kept, b)
		}
	}
	blocks = kept
	if len(blocks) == 0 {
		return tx.Commit(m.Ctx)
	}
	numWorkers := m.workerCount("Refreshing stale blocks")
	if err := m.computeLeafHashes(pool, tx, fmt.Sprint(nodeName), blocks, numWorkers, "Refreshing stale blocks:"); err != nil {
		return err
	}
	if err := m.buildParentNodes(tx); err != nil {
		return err
	}
	affected := make([]int64, 0, len(blocks))
	for _, b := range blocks {
		affected = append(affected, b.NodePosition)
	}
	if err := queries.ClearDirtyFlags(m.Ctx, tx, mtreeTableName, affected); err != nil {
		return err
	}
	return tx.Commit(m.Ctx)
}

func (m *MerkleTreeTask) findMismatchedLeaves(pool1, pool2 *pgxpool.Pool, parentLevel int, parentPosition int64) (map[int64]bool, error) {
	mismatched := make(map[int64]bool)
	mtreeTableIdentifier := pgx.Identifier{m.aceSchema(), fmt.Sprintf("ace_mtree_%s_%s", m.Schema, m.Table)}
	mtreeTableName := mtreeTableIdentifier.Sanitize()

	children1, err := queries.GetNodeChildren(m.Ctx, pool1, mtreeTableName, parentLevel, int(parentPosition))
	if err != nil {
		return nil, err
	}
	children2, err := queries.GetNodeChildren(m.Ctx, pool2, mtreeTableName, parentLevel, int(parentPosition))
	if err != nil {
		return nil, err
	}

	maxLen := max(len(children1), len(children2))

	for i := range maxLen {
		var child1, child2 *types.NodeChild
		if i < len(children1) {
			child1 = &children1[i]
		}
		if i < len(children2) {
			child2 = &children2[i]
		}

		if child1 == nil || child2 == nil {
			existingChild := child1
			if existingChild == nil {
				existingChild = child2
			}
			if existingChild.NodeLevel == 0 {
				mismatched[existingChild.NodePosition] = true
			} else {
				// To handle structural differences, we must recurse using the node that has children.
				// But we need to decide which pool to use to continue traversal.
				// We pass both pools down and let the recursive call figure it out.
				childMismatches, err := m.findMismatchedLeaves(pool1, pool2, existingChild.NodeLevel, existingChild.NodePosition)
				if err != nil {
					return nil, err
				}
				for pos := range childMismatches {
					mismatched[pos] = true
				}
			}
		} else if !bytes.Equal(child1.NodeHash, child2.NodeHash) {
			if child1.NodeLevel == 0 {
				mismatched[child1.NodePosition] = true
			} else {
				childMismatches, err := m.findMismatchedLeaves(pool1, pool2, child1.NodeLevel, child1.NodePosition)
				if err != nil {
					return nil, err
				}
				for pos := range childMismatches {
					mismatched[pos] = true
				}
			}
		}
	}

	return mismatched, nil
}

// getPkeyBatches returns the key ranges that cover the mismatched leaves of
// both nodes, in key order. Neighbour ranges share a bound; the rows at a
// shared bound are compared only in the first of the two ranges.
//
// The leaves of the two nodes can have different bounds after an update, so
// the ranges are built from the bounds of both. The server of the first
// node sorts the bounds and builds the ranges, with the types and the
// collations of the key columns there: the client never compares two key
// values.
func (m *MerkleTreeTask) getPkeyBatches(pool1, pool2 *pgxpool.Pool, node1 string, mismatchedPositions []int64) ([]queries.KeyRange, error) {
	mtreeTableIdentifier := pgx.Identifier{m.aceSchema(), fmt.Sprintf("ace_mtree_%s_%s", m.Schema, m.Table)}
	mtreeTableName := mtreeTableIdentifier.Sanitize()

	leafRanges1, err := queries.GetLeafRanges(m.Ctx, pool1, mtreeTableName, mismatchedPositions, m.SimplePrimaryKey, m.Key)
	if err != nil {
		return nil, err
	}
	leafRanges2, err := queries.GetLeafRanges(m.Ctx, pool2, mtreeTableName, mismatchedPositions, m.SimplePrimaryKey, m.Key)
	if err != nil {
		return nil, err
	}

	collations, err := queries.GetCollations(m.Ctx, pool1, m.Schema, m.Table)
	if err != nil {
		return nil, err
	}
	allRanges := append(leafRanges1, leafRanges2...)
	return queries.MtreeDiffRanges(m.Ctx, pool1, m.Key, m.nodeCastTypes(node1), collations, allRanges)
}

// mergeBlocks merges each leaf of blocksToMerge with the next leaf when the
// two hold few rows. castTypes are the cast types of the node of tx.
func (m *MerkleTreeTask) mergeBlocks(tx pgx.Tx, castTypes map[string]string, blocksToMerge []types.BlockRange) ([]int64, error) {
	mtreeTableIdentifier := pgx.Identifier{m.aceSchema(), fmt.Sprintf("ace_mtree_%s_%s", m.Schema, m.Table)}
	mtreeTableName := mtreeTableIdentifier.Sanitize()
	isComposite := !m.SimplePrimaryKey
	var modifiedPositions []int64

	if err := queries.DeleteParentNodes(m.Ctx, tx, mtreeTableName); err != nil {
		return nil, fmt.Errorf("failed to delete parent nodes: %w", err)
	}

	mergedPositions := make(map[int64]bool)

	for _, blk := range blocksToMerge {
		pos := blk.NodePosition

		if mergedPositions[pos] {
			continue
		}

		currentBlock, err := queries.GetBlockWithCount(m.Ctx, tx, mtreeTableName, m.keyTypeName(), m.Schema, m.Table, m.Key, isComposite, pos)
		if err != nil {
			return nil, fmt.Errorf("failed to get current block %d with count: %w", pos, err)
		}
		if currentBlock == nil {
			continue
		}

		// Attempt to merge with the next block
		nextBlock, err := queries.GetBlockWithCount(m.Ctx, tx, mtreeTableName, m.keyTypeName(), m.Schema, m.Table, m.Key, isComposite, pos+1)
		if err != nil {
			return nil, fmt.Errorf("failed to get next block for %d: %w", pos, err)
		}

		if nextBlock != nil && (currentBlock.Count+nextBlock.Count < int64(float64(m.BlockSize)*1.5)) {
			err = queries.UpdateBlockRangeEnd(m.Ctx, tx, mtreeTableName, m.Key, castTypes, nextBlock.RangeEnd, currentBlock.NodePosition)
			if err != nil {
				return nil, err
			}

			if err := queries.DeleteBlock(m.Ctx, tx, mtreeTableName, nextBlock.NodePosition); err != nil {
				return nil, err
			}
			modifiedPositions = append(modifiedPositions, currentBlock.NodePosition)
			mergedPositions[nextBlock.NodePosition] = true
		}
	}
	return modifiedPositions, nil
}

func (m *MerkleTreeTask) buildParentNodes(conn queries.DBQuerier) error {
	mtreeTableIdentifier := pgx.Identifier{m.aceSchema(), fmt.Sprintf("ace_mtree_%s_%s", m.Schema, m.Table)}
	mtreeTableName := mtreeTableIdentifier.Sanitize()

	var err error
	if tx, ok := conn.(pgx.Tx); ok {
		err = queries.DeleteParentNodes(m.Ctx, tx, mtreeTableName)
	} else if pool, ok := conn.(*pgxpool.Pool); ok {
		err = queries.DeleteParentNodes(m.Ctx, pool, mtreeTableName)
	} else {
		return fmt.Errorf("unsupported connection type for DeleteParentNodes")
	}

	if err != nil {
		return err
	}

	level := 0
	for {
		var count int
		var buildErr error
		if tx, ok := conn.(pgx.Tx); ok {
			count, buildErr = queries.BuildParentNodes(m.Ctx, tx, mtreeTableName, level)
		} else if pool, ok := conn.(*pgxpool.Pool); ok {
			count, buildErr = queries.BuildParentNodes(m.Ctx, pool, mtreeTableName, level)
		} else {
			return fmt.Errorf("unsupported connection type for BuildParentNodes")
		}

		if buildErr != nil {
			return fmt.Errorf("failed to build parent nodes at level %d: %w", level, buildErr)
		}
		if count <= 1 {
			break
		}
		level++
	}

	return nil
}

// computeLeafHashes hashes the given leaves on one node and stores the
// hashes in the tree. mtree update and the refresh of stale leaves use it.
// It hashes with hashBlocksOnNodes, as mtree build does, so every path
// computes a leaf hash the same way.
func (m *MerkleTreeTask) computeLeafHashes(pool *pgxpool.Pool, tx pgx.Tx, nodeName string, ranges []types.BlockRange, numWorkers int, barMessage string) error {
	mtreeTableName := pgx.Identifier{m.aceSchema(), fmt.Sprintf("ace_mtree_%s_%s", m.Schema, m.Table)}.Sanitize()

	in := make(chan slicer.Block, len(ranges))
	for i, r := range ranges {
		in <- slicer.Block{Seq: i, Start: r.RangeStart, End: r.RangeEnd}
	}
	close(in)

	pools := map[string]*pgxpool.Pool{nodeName: pool}
	blocks, hashes, err := m.hashBlocksOnNodes(m.Ctx, pools, []string{nodeName}, in, numWorkers, barMessage, func() {})
	if err != nil {
		return err
	}

	leafHashes := make(map[int64][]byte, len(blocks))
	for idx, b := range blocks {
		leafHashes[ranges[b.Seq].NodePosition] = hashes[nodeName][idx]
	}
	if err := queries.UpdateLeafHashesBatch(m.Ctx, tx, mtreeTableName, leafHashes); err != nil {
		return fmt.Errorf("failed to update leaf hashes in batch: %w", err)
	}
	return nil
}

// leafHashers hash blocks on every node, with a fixed number of workers per
// node. The workers of a node share one cursor over the list of blocks, so
// every node reads the list at its own pace. After the first error the list
// is stopped and the workers end.
type leafHashers struct {
	m      *MerkleTreeTask
	ctx    context.Context
	cancel context.CancelFunc
	bar    *mpb.Bar
	onErr  func()
	list   *slicer.BlockList
	wg     sync.WaitGroup
	mu     sync.Mutex
	hashes map[string]map[int][]byte
	failed atomic.Bool
	once   sync.Once
	err    error
}

func (m *MerkleTreeTask) startLeafHashers(ctx context.Context, pools map[string]*pgxpool.Pool, nodeNames []string, numWorkers int, bar *mpb.Bar, onErr func()) *leafHashers {
	ctx, cancel := context.WithCancel(ctx)
	lh := &leafHashers{
		m: m, ctx: ctx, cancel: cancel, bar: bar, onErr: onErr,
		list:   slicer.NewBlockList(),
		hashes: make(map[string]map[int][]byte, len(nodeNames)),
	}
	for _, name := range nodeNames {
		lh.hashes[name] = make(map[int][]byte)
		cur := lh.list.NewCursor()
		for w := 0; w < numWorkers; w++ {
			lh.wg.Add(1)
			go lh.work(name, pools[name], cur)
		}
	}
	return lh
}

// work hashes the leaves that cur gives on node name until the list ends. The
// first error stops every worker.
func (lh *leafHashers) work(name string, pool *pgxpool.Pool, cur *slicer.Cursor) {
	defer lh.wg.Done()
	m := lh.m
	for {
		idx, b, ok := cur.Next()
		if !ok {
			return
		}
		h, err := queries.ComputeLeafHashes(lh.ctx, pool, m.Schema, m.Table, m.Key, m.nodeCastTypes(name), b.Start, b.End, m.Cols, m.hashForms[name])
		if err != nil {
			lh.fail(fmt.Errorf("failed to compute leaf hash for block %q-%q on node %s: %w", b.Start, b.End, name, err))
			return
		}
		lh.mu.Lock()
		lh.hashes[name][idx] = h
		lh.mu.Unlock()
		lh.bar.Increment()
	}
}

// fail keeps the first error, stops the list and cancels the queries that
// the other workers still run, so all workers end at once.
func (lh *leafHashers) fail(err error) {
	lh.once.Do(func() {
		lh.err = err
		lh.failed.Store(true)
		lh.list.Stop()
		lh.cancel()
		lh.onErr()
	})
}

// wait closes the list and waits for the workers.
func (lh *leafHashers) wait() error {
	lh.list.Close()
	lh.wg.Wait()
	lh.cancel()
	return lh.err
}

// hashBlocksOnNodes hashes every block from in on every node, with
// numWorkers workers per node, while blocks still arrive. It returns the
// blocks in arrival order and, per node, the leaf hash of each block keyed
// by its index in that order. It always reads in until it is closed. On the
// first error it calls onErr, so the producer can stop, and returns that
// error.
func (m *MerkleTreeTask) hashBlocksOnNodes(ctx context.Context, pools map[string]*pgxpool.Pool, nodeNames []string, in <-chan slicer.Block, numWorkers int, barMessage string, onErr func()) ([]slicer.Block, map[string]map[int][]byte, error) {
	p := mpb.New(mpb.WithOutput(os.Stderr))
	bar := p.AddBar(0,
		mpb.BarRemoveOnComplete(),
		mpb.PrependDecorators(
			decor.Name(barMessage, decor.WC{W: 25}),
			decor.CountersNoUnit("%d / %d", decor.WCSyncWidth),
		),
		mpb.AppendDecorators(
			decor.Elapsed(decor.ET_STYLE_GO),
		),
	)
	lh := m.startLeafHashers(ctx, pools, nodeNames, numWorkers, bar, onErr)

	for b := range in {
		if lh.failed.Load() {
			continue
		}
		idx := lh.list.Add(b)
		if idx < 0 {
			// A worker has stopped the list after an error.
			continue
		}
		bar.SetTotal(int64((idx+1)*len(nodeNames)), false)
	}
	err := lh.wait()
	bar.SetTotal(-1, true)
	p.Wait()
	if err != nil {
		return nil, nil, err
	}
	return lh.list.Blocks(), lh.hashes, nil
}

// insertBlockRanges adds the ranges of the leaves on a node with the cast
// types castTypes, and checks that the leaves follow each other. CDC takes
// the leaf of a key as the leaf with the largest start that is not greater
// than the key, which is the leaf that holds the key only when the leaves
// follow each other. Ranges from a file are not checked anywhere else.
func (m *MerkleTreeTask) insertBlockRanges(conn queries.DBQuerier, castTypes map[string]string, ranges []types.BlockRange) error {
	mtreeTable := pgx.Identifier{m.aceSchema(), fmt.Sprintf("ace_mtree_%s_%s", m.Schema, m.Table)}.Sanitize()
	if err := queries.InsertBlockRanges(m.Ctx, conn, mtreeTable, m.Key, castTypes, ranges); err != nil {
		return err
	}
	pos, found, err := queries.FindLeafOutOfOrder(m.Ctx, conn, mtreeTable)
	if err != nil {
		return err
	}
	if found {
		return m.leafOutOfOrderError(pos)
	}
	return nil
}

// checkRangesFile checks, on the node nodeName, that the leaves from the
// ranges file follow each other, before the table joins the publication. It
// builds the leaves in a transaction that it rolls back, so a bad file
// leaves the cluster as it was, and the metadata row that it writes with
// shape is not kept. All nodes have the same collation of the key, so one
// node is enough.
func (m *MerkleTreeTask) checkRangesFile(pool *pgxpool.Pool, nodeName string, totalRows int64, ranges []types.BlockRange, shape queries.TableShape) error {
	tx, err := pool.Begin(m.Ctx)
	if err != nil {
		return fmt.Errorf("failed to begin transaction on node %s: %w", nodeName, err)
	}
	defer tx.Rollback(m.Ctx)
	if err := m.createMtreeObjects(tx, totalRows, len(ranges), shape, "0/0"); err != nil {
		return fmt.Errorf("failed to create mtree objects on node %s: %w", nodeName, err)
	}
	if err := m.insertBlockRanges(tx, m.nodeCastTypes(nodeName), ranges); err != nil {
		return fmt.Errorf("failed to check the ranges of %s on node %s: %w", m.RangesFile, nodeName, err)
	}
	return nil
}

// createMtreeObjects writes the metadata row of the tree in tx, with the
// current hash version and the basis encoding of the run, and creates the
// tree table and its parent nodes. A tree table and a key type of the table
// that already exist are dropped first. shape is the table shape the leaves
// were hashed for, and the tree is valid for changes from validFromLSN on.
func (m *MerkleTreeTask) createMtreeObjects(tx pgx.Tx, totalRows int64, numBlocks int, shape queries.TableShape, validFromLSN string) error {

	// Schema and the bytea_xor function are created by MtreeInit's Phase A
	// and are required for BuildMtree to make sense (build needs the CDC
	// publication and metadata that init sets up — if init ran, schema and
	// XOR function exist). Recreating them here is redundant, and on Spock
	// clusters CREATE OR REPLACE FUNCTION unconditionally writes to
	// pg_proc, so it races with Spock's DDL apply of the matching
	// replicated DDL from n1's own build — producing SQLSTATE XX000
	// "tuple concurrently updated". The CREATE TABLE IF NOT EXISTS below
	// is race-safe because IF NOT EXISTS short-circuits when the relation
	// already exists.
	err := queries.CreateMetadataTable(m.Ctx, tx)
	if err != nil {
		return fmt.Errorf("failed to create metadata table: %w", err)
	}

	// ACE does not upgrade a metadata table of an earlier release.
	err = queries.CheckMetadataTable(m.Ctx, tx)
	if err != nil {
		return fmt.Errorf("failed to check metadata table: %w", err)
	}

	err = queries.UpdateMetadata(m.Ctx, tx, m.Schema, m.Table, totalRows, m.BlockSize, numBlocks, !m.SimplePrimaryKey, queries.CurrentHashVersion, m.hashBasis, shape, validFromLSN)
	if err != nil {
		return fmt.Errorf("failed to update metadata: %w", err)
	}

	mtreeTableIdentifier := pgx.Identifier{m.aceSchema(), fmt.Sprintf("ace_mtree_%s_%s", m.Schema, m.Table)}
	mtreeTableName := mtreeTableIdentifier.Sanitize()
	err = queries.DropMtreeTable(m.Ctx, tx, mtreeTableName)
	if err != nil {
		return fmt.Errorf("failed to render drop mtree table sql: %w", err)
	}

	boundTypes, err := m.keyBoundTypes(tx)
	if err != nil {
		return err
	}
	if m.SimplePrimaryKey {
		err = queries.CreateSimpleMtreeTable(m.Ctx, tx, mtreeTableName, boundTypes[0])
		if err != nil {
			return fmt.Errorf("failed to render create simple mtree table sql: %w", err)
		}
	} else {
		keyTypeColumns := make([]string, len(m.Key))
		for i, col := range m.Key {
			keyTypeColumns[i] = fmt.Sprintf("%s %s", pgx.Identifier{col}.Sanitize(), boundTypes[i])
		}

		compositeTypeName := m.keyTypeName()

		err = queries.DropCompositeType(m.Ctx, tx, compositeTypeName)
		if err != nil {
			return fmt.Errorf("failed to render drop composite type sql: %w", err)
		}

		err = queries.CreateCompositeType(m.Ctx, tx, compositeTypeName, strings.Join(keyTypeColumns, ", "))
		if err != nil {
			return fmt.Errorf("failed to render create composite type sql: %w", err)
		}

		err = queries.CreateCompositeMtreeTable(m.Ctx, tx, mtreeTableName, compositeTypeName)
		if err != nil {
			return fmt.Errorf("failed to render create composite mtree table sql: %w", err)
		}
	}
	err = m.buildParentNodes(tx)
	if err != nil {
		return err
	}

	return nil
}

// keyTypeName returns the quoted name of the composite type that stores the
// leaf bounds of a tree with a composite key.
func (m *MerkleTreeTask) keyTypeName() string {
	return pgx.Identifier{m.aceSchema(), fmt.Sprintf("%s_%s_key_type", m.Schema, m.Table)}.Sanitize()
}

// keyBoundTypes reads the key columns of the table on one node and returns,
// for each of them in key order, the type and the collation of the columns
// that store the leaf bounds.
func (m *MerkleTreeTask) keyBoundTypes(db queries.DBQuerier) ([]string, error) {
	castTypes, err := queries.GetCastTypes(m.Ctx, db, m.Schema, m.Table)
	if err != nil {
		return nil, err
	}
	collations, err := queries.GetCollations(m.Ctx, db, m.Schema, m.Table)
	if err != nil {
		return nil, err
	}
	return queries.KeyBoundTypes(m.Key, castTypes, collations)
}

// checkBoundTypes refuses a tree on one node whose bound columns are not the
// columns that a build creates now with the current key: bound columns
// without the collation of the key column, a key column whose type or
// collation changed after the build, or a composite key whose columns are
// not the attributes of the key type in the same order. A key of such a tree
// can be compared with the bounds in another order than the order the leaves
// were cut in, so the tree cannot be used; a new build makes the bound
// columns again. The check compares the exact text of type and collation and
// does not try to decide whether another text gives the same order: bound
// columns are never changed in place, so another text means that the tree is
// not from this build.
func (m *MerkleTreeTask) checkBoundTypes(db queries.DBQuerier, nodeName any) error {
	cols, err := m.wantBoundColumns(db)
	if err != nil {
		return fmt.Errorf("error reading the key types on node %s: %w", nodeName, err)
	}
	have := make(map[string][]queries.BoundType)
	for _, c := range cols {
		if _, ok := have[c.relation]; ok {
			continue
		}
		have[c.relation], err = queries.GetBoundTypes(m.Ctx, db, c.relation)
		if err != nil {
			return fmt.Errorf("error reading the leaf bound types on node %s: %w", nodeName, err)
		}
	}
	for _, c := range cols {
		got := "no column"
		if i := slices.IndexFunc(have[c.relation], func(b queries.BoundType) bool { return b.Column == c.column }); i >= 0 {
			got = have[c.relation][i].Type
		}
		if got != c.want {
			return fmt.Errorf("the Merkle tree of %s.%s on node %s stores the leaf bounds of key column %s in %s.%s as %s, but the key needs %s; "+
				"the tree was built by an earlier ACE or the key column changed since the build. "+
				"Rebuild the tree: run 'mtree teardown-table' and then 'mtree build'",
				m.Schema, m.Table, nodeName, c.keyColumn, c.relation, c.column, got, c.want)
		}
	}
	if m.SimplePrimaryKey {
		return nil
	}
	// The attributes of the key type are the key columns that cut the
	// leaves, in key order. A row of the table is cast to the key type by
	// position, so the same columns in another order do not match.
	stored := make([]string, 0, len(m.Key))
	for _, b := range have[m.keyTypeName()] {
		stored = append(stored, b.Column)
	}
	if !slices.Equal(stored, m.Key) {
		return fmt.Errorf("the Merkle tree of %s.%s on node %s stores the leaf bounds of the key (%s), but the key is (%s); "+
			"rebuild the tree: run 'mtree teardown-table' and then 'mtree build'",
			m.Schema, m.Table, nodeName, strings.Join(stored, ", "), strings.Join(m.Key, ", "))
	}
	return nil
}

// boundColumn is one column that stores leaf bounds, with the type that a
// build gives it. keyColumn names the key columns whose bounds it stores.
type boundColumn struct {
	relation  string
	column    string
	keyColumn string
	want      string
}

// wantBoundColumns returns every column that stores leaf bounds of the tree
// on one node, with the type that a build gives it: range_start and
// range_end of the tree table and, for a composite key, each attribute of
// the key type, which is then the type of range_start and range_end. The
// bound check compares exactly these columns, so every column that stores
// bounds must be in this list.
func (m *MerkleTreeTask) wantBoundColumns(db queries.DBQuerier) ([]boundColumn, error) {
	want, err := m.keyBoundTypes(db)
	if err != nil {
		return nil, err
	}
	var cols []boundColumn
	rangeType := want[0]
	keyColumn := pgx.Identifier{m.Key[0]}.Sanitize()
	if !m.SimplePrimaryKey {
		keyType := m.keyTypeName()
		quoted := make([]string, len(m.Key))
		for i, col := range m.Key {
			quoted[i] = pgx.Identifier{col}.Sanitize()
			cols = append(cols, boundColumn{keyType, col, quoted[i], want[i]})
		}
		rangeType, err = queries.GetTypeText(m.Ctx, db, keyType)
		if err != nil {
			return nil, err
		}
		keyColumn = strings.Join(quoted, ", ")
	}
	treeTable := pgx.Identifier{m.aceSchema(), fmt.Sprintf("ace_mtree_%s_%s", m.Schema, m.Table)}.Sanitize()
	for _, col := range []string{"range_start", "range_end"} {
		cols = append(cols, boundColumn{treeTable, col, keyColumn, rangeType})
	}
	return cols, nil
}

// createLeafIndex gives the new tree table mtreeTable, in tx, the leaf index
// that lets CDC find the leaf of a key with one probe. A tree with a bound
// too large for an index entry gets no index; CDC then finds the same leaf
// by a scan of the leaves, only slower. The index is created after the
// leaves, so a large bound cannot stop the build.
func (m *MerkleTreeTask) createLeafIndex(tx pgx.Tx, mtreeTable string) error {
	sp, err := tx.Begin(m.Ctx)
	if err != nil {
		return fmt.Errorf("failed to begin a savepoint: %w", err)
	}
	defer sp.Rollback(m.Ctx)
	err = queries.CreateMtreeLeafIndex(m.Ctx, sp, mtreeTable)
	if errors.Is(err, queries.ErrNoLeafIndex) {
		logger.Info("Merkle tree %s gets no leaf index, so CDC on this tree reads all leaves to find the leaf of a key: %v", mtreeTable, err)
		return sp.Rollback(m.Ctx)
	}
	if err != nil {
		return err
	}
	return sp.Commit(m.Ctx)
}

// ResultBase returns the base name of the result of the last table-diff, or
// "" if the run stopped before it named its result.
func (m *MerkleTreeTask) ResultBase() string {
	if m.result == nil {
		return ""
	}
	return m.result.Base()
}

// ResultDir returns the result directory that the last table-diff
// published, or "" if it published none.
func (m *MerkleTreeTask) ResultDir() string {
	return m.DiffResultDir
}

// AddToSummary records the table of the last table-diff in s as a compared
// table.
func (m *MerkleTreeTask) AddToSummary(s *utils.RunSummary) {
	s.AddTable(m.DiffResultDir, m.DiffResult.Summary.DiffRowsCount)
}
