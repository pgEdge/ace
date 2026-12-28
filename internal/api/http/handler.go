package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/pgedge/ace/internal/consistency/diff"
	"github.com/pgedge/ace/internal/consistency/mtree"
	"github.com/pgedge/ace/internal/consistency/repair"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/logger"
	"github.com/pgedge/ace/pkg/taskstore"
)

type tableDiffRequest struct {
	target

	Table             string  `json:"table"`
	DBName            string  `json:"dbname"`
	BlockSize         int     `json:"block_size"`
	Concurrency       float64 `json:"concurrency_factor"`
	CompareUnitSize   int     `json:"compare_unit_size"`
	MaxDiffRows       int64   `json:"max_diff_rows"`
	MaxConnections    int     `json:"max_connections"`
	Slicer            string  `json:"slicer"`
	TableFilter       string  `json:"table_filter"`
	Output            string  `json:"output"`
	OverrideBlockSize bool    `json:"override_block_size"`
	Quiet             bool    `json:"quiet"`
}

type tableRerunRequest struct {
	target

	DiffFile string `json:"diff_file"`
	DBName   string `json:"dbname"`
	Output   string `json:"output"`
	Quiet    bool   `json:"quiet"`
}

type tableRepairRequest struct {
	target

	Table          string `json:"table"`
	DBName         string `json:"dbname"`
	DiffFile       string `json:"diff_file"`
	RepairPlan     string `json:"repair_plan"`
	SourceOfTruth  string `json:"source_of_truth"`
	Quiet          bool   `json:"quiet"`
	DryRun         bool   `json:"dry_run"`
	InsertOnly     bool   `json:"insert_only"`
	UpsertOnly     bool   `json:"upsert_only"`
	FireTriggers   bool   `json:"fire_triggers"`
	GenerateReport bool   `json:"generate_report"`
	FixNulls       bool   `json:"fix_nulls"`
	Bidirectional  bool   `json:"bidirectional"`
	PreserveOrigin bool   `json:"preserve_origin"`
}

type spockDiffRequest struct {
	target

	DBName string `json:"dbname"`
	Output string `json:"output"`
}

type schemaDiffRequest struct {
	target

	Schema            string  `json:"schema"`
	DBName            string  `json:"dbname"`
	SkipTables        string  `json:"skip_tables"`
	SkipFile          string  `json:"skip_file"`
	DDLOnly           bool    `json:"ddl_only"`
	BlockSize         int     `json:"block_size"`
	Concurrency       float64 `json:"concurrency_factor"`
	CompareUnitSize   int     `json:"compare_unit_size"`
	MaxConnections    int     `json:"max_connections"`
	Slicer            string  `json:"slicer"`
	Output            string  `json:"output"`
	OverrideBlockSize bool    `json:"override_block_size"`
	Quiet             bool    `json:"quiet"`
}

type repsetDiffRequest struct {
	target

	Repset            string  `json:"repset"`
	DBName            string  `json:"dbname"`
	SkipTables        string  `json:"skip_tables"`
	SkipFile          string  `json:"skip_file"`
	BlockSize         int     `json:"block_size"`
	Concurrency       float64 `json:"concurrency_factor"`
	CompareUnitSize   int     `json:"compare_unit_size"`
	MaxConnections    int     `json:"max_connections"`
	Slicer            string  `json:"slicer"`
	Output            string  `json:"output"`
	OverrideBlockSize bool    `json:"override_block_size"`
	Quiet             bool    `json:"quiet"`
}

// mtreeClusterRequest has what every mtree request has.
type mtreeClusterRequest struct {
	target

	DBName string `json:"dbname"`
	Quiet  bool   `json:"quiet"`
}

type mtreeTeardownRequest struct {
	mtreeClusterRequest

	Force bool `json:"force"`
}

type mtreeTableRequest struct {
	mtreeClusterRequest

	Table string `json:"table"`
}

type mtreeBuildRequest struct {
	mtreeTableRequest

	BlockSize         int     `json:"block_size"`
	MaxCPURatio       float64 `json:"max_cpu_ratio"`
	MaxConnections    int     `json:"max_connections"`
	OverrideBlockSize bool    `json:"override_block_size"`
	Analyse           bool    `json:"analyse"`
	WriteRanges       bool    `json:"write_ranges"`
	RangesFile        string  `json:"ranges_file"`
}

type mtreeUpdateRequest struct {
	mtreeTableRequest

	MaxCPURatio    float64 `json:"max_cpu_ratio"`
	MaxConnections int     `json:"max_connections"`
	Rebalance      bool    `json:"rebalance"`
}

type mtreeDiffRequest struct {
	mtreeTableRequest

	MaxCPURatio    float64 `json:"max_cpu_ratio"`
	MaxConnections int     `json:"max_connections"`
	Output         string  `json:"output"`
	SkipUpdate     bool    `json:"skip_update"`
}

type taskSubmissionResponse struct {
	TaskID string `json:"task_id"`
	Status string `json:"status"`
}

type taskStatusResponse struct {
	TaskID      string         `json:"task_id"`
	TaskType    string         `json:"task_type"`
	Status      string         `json:"status"`
	Cluster     string         `json:"cluster"`
	Schema      string         `json:"schema,omitempty"`
	Table       string         `json:"table,omitempty"`
	Repset      string         `json:"repset,omitempty"`
	StartedAt   string         `json:"started_at,omitempty"`
	FinishedAt  string         `json:"finished_at,omitempty"`
	TimeTaken   float64        `json:"time_taken,omitempty"`
	TaskContext map[string]any `json:"task_context,omitempty"`
}

// diffCommand is a command that compares rows.
type diffCommand interface {
	diff.Command
	Common() *diff.DiffCommand
}

// startDiff gives cmd what the server knows, checks it and makes it a task of
// the server.
func startDiff(env taskEnv, cmd diffCommand) (*apiTask, error) {
	common := cmd.Common()
	common.ClusterName = env.cluster
	common.Nodes = env.nodes
	common.ClientRole = env.role
	common.StoreOptions = env.store
	common.Ctx = env.ctx
	if err := check(cmd); err != nil {
		return nil, err
	}
	return &apiTask{id: common.TaskID, run: func(ctx context.Context) error {
		common.Ctx = ctx
		return cmd.ExecuteTask()
	}}, nil
}

func (s *APIServer) prepareTableDiff(env taskEnv, req *tableDiffRequest) (*apiTask, error) {
	table, err := required("table", req.Table)
	if err != nil {
		return nil, err
	}
	cfg := config.Get()

	task := diff.NewTableDiffTask()
	task.QualifiedTableName = table
	task.DBName = strings.TrimSpace(req.DBName)
	task.BlockSize = s.resolveBlockSize(cfg, req.BlockSize)
	task.ConcurrencyFactor = s.resolveConcurrency(cfg, req.Concurrency)
	task.CompareUnitSize = s.resolveCompareUnitSize(cfg, req.CompareUnitSize)
	task.MaxDiffRows = s.resolveMaxDiffRows(cfg, req.MaxDiffRows)
	task.MaxConnections = req.MaxConnections
	task.Slicer = strings.TrimSpace(req.Slicer)
	task.Output = strings.TrimSpace(req.Output)
	task.TableFilter = strings.TrimSpace(req.TableFilter)
	task.OverrideBlockSize = req.OverrideBlockSize
	task.QuietMode = req.Quiet
	return startDiff(env, task)
}

func (s *APIServer) prepareSchemaDiff(env taskEnv, req *schemaDiffRequest) (*apiTask, error) {
	schema, err := required("schema", req.Schema)
	if err != nil {
		return nil, err
	}
	cfg := config.Get()

	task := diff.NewSchemaDiffTask()
	task.SchemaName = schema
	task.DBName = strings.TrimSpace(req.DBName)
	task.SkipTables = req.SkipTables
	task.SkipFile = req.SkipFile
	task.QuietMode = req.Quiet
	task.DDLOnly = req.DDLOnly
	task.BlockSize = s.resolveBlockSize(cfg, req.BlockSize)
	task.ConcurrencyFactor = s.resolveConcurrency(cfg, req.Concurrency)
	task.CompareUnitSize = s.resolveCompareUnitSize(cfg, req.CompareUnitSize)
	task.MaxConnections = req.MaxConnections
	task.Slicer = strings.TrimSpace(req.Slicer)
	task.Output = strings.TrimSpace(req.Output)
	task.OverrideBlockSize = req.OverrideBlockSize
	return startDiff(env, task)
}

func (s *APIServer) prepareRepsetDiff(env taskEnv, req *repsetDiffRequest) (*apiTask, error) {
	repset, err := required("repset", req.Repset)
	if err != nil {
		return nil, err
	}
	cfg := config.Get()

	task := diff.NewRepsetDiffTask()
	task.RepsetName = repset
	task.DBName = strings.TrimSpace(req.DBName)
	task.SkipTables = req.SkipTables
	task.SkipFile = req.SkipFile
	task.QuietMode = req.Quiet
	task.BlockSize = s.resolveBlockSize(cfg, req.BlockSize)
	task.ConcurrencyFactor = s.resolveConcurrency(cfg, req.Concurrency)
	task.CompareUnitSize = s.resolveCompareUnitSize(cfg, req.CompareUnitSize)
	task.MaxConnections = req.MaxConnections
	task.Slicer = strings.TrimSpace(req.Slicer)
	task.Output = strings.TrimSpace(req.Output)
	task.OverrideBlockSize = req.OverrideBlockSize
	return startDiff(env, task)
}

func (s *APIServer) resolveBlockSize(cfg *config.Config, requested int) int {
	if requested > 0 {
		return requested
	}
	if cfg != nil {
		return cfg.TableDiff.BlockSize()
	}
	return config.DefaultBlockSize
}

func (s *APIServer) resolveConcurrency(cfg *config.Config, requested float64) float64 {
	if requested > 0 {
		return requested
	}
	if cfg != nil && cfg.TableDiff.ConcurrencyFactor > 0 {
		return cfg.TableDiff.ConcurrencyFactor
	}
	return config.DefaultConcurrencyFactor
}

// resolveCompareUnitSize returns the compare unit size of a request: the
// requested value, else table_diff.compare_unit_size from the configuration
// file, else 0. The value is no longer used; a run that gets one warns.
func (s *APIServer) resolveCompareUnitSize(cfg *config.Config, requested int) int {
	if requested > 0 {
		return requested
	}
	if cfg != nil && cfg.TableDiff.CompareUnitSize > 0 {
		return cfg.TableDiff.CompareUnitSize
	}
	return 0
}

func (s *APIServer) resolveMaxDiffRows(cfg *config.Config, requested int64) int64 {
	if requested > 0 {
		return requested
	}
	if cfg != nil && cfg.TableDiff.MaxDiffRows > 0 {
		return cfg.TableDiff.MaxDiffRows
	}
	return 0
}

// prepareTableRerun returns the task that compares the rows of an existing diff
// again. The diff and the nodes are checked only when the task runs.
func prepareTableRerun(env taskEnv, req *tableRerunRequest) (*apiTask, error) {
	diffFile, err := required("diff_file", req.DiffFile)
	if err != nil {
		return nil, err
	}
	output, err := utils.NormalizeDiffOutput(req.Output)
	if err != nil {
		return nil, err
	}

	task := diff.NewTableDiffTask()
	task.Mode = "rerun"
	task.ClusterName = env.cluster
	task.DiffFilePath = diffFile
	task.Output = output
	task.DBName = strings.TrimSpace(req.DBName)
	task.Nodes = env.nodes
	task.QuietMode = req.Quiet
	task.ClientRole = env.role
	task.StoreOptions = env.store
	return &apiTask{id: task.TaskID, run: func(ctx context.Context) error {
		task.Ctx = ctx
		return task.ExecuteTask()
	}}, nil
}

// prepareTableRepair returns the task that repairs a table from a diff.
func prepareTableRepair(env taskEnv, req *tableRepairRequest) (*apiTask, error) {
	table, err := required("table", req.Table)
	if err != nil {
		return nil, err
	}
	diffFile, err := required("diff_file", req.DiffFile)
	if err != nil {
		return nil, err
	}

	task := repair.NewTableRepairTask()
	task.ClusterName = env.cluster
	task.QualifiedTableName = table
	task.DBName = strings.TrimSpace(req.DBName)
	task.Nodes = env.nodes
	task.DiffFilePath = diffFile
	task.RepairPlanPath = strings.TrimSpace(req.RepairPlan)
	task.SourceOfTruth = strings.TrimSpace(req.SourceOfTruth)
	task.QuietMode = req.Quiet
	task.DryRun = req.DryRun
	task.InsertOnly = req.InsertOnly
	task.UpsertOnly = req.UpsertOnly
	task.FireTriggers = req.FireTriggers
	task.GenerateReport = req.GenerateReport
	task.FixNulls = req.FixNulls
	task.Bidirectional = req.Bidirectional
	task.PreserveOrigin = req.PreserveOrigin
	task.Ctx = env.ctx
	task.ClientRole = env.role
	task.InvokeMethod = "api"
	task.StoreOptions = env.store

	// The preparation takes the table on the nodes, so a table that
	// another repair works with gets 409 Conflict at once. The task keeps
	// the connections that hold the table until it ends.
	if err := task.ValidateAndPrepare(); err != nil {
		return nil, err
	}
	return &apiTask{
		id: task.TaskID,
		run: func(ctx context.Context) error {
			task.Ctx = ctx
			return task.Run(true)
		},
		release: task.Close,
	}, nil
}

// prepareSpockDiff returns the task that compares the Spock metadata of the
// nodes. Its report is json if the request does not name another format.
func prepareSpockDiff(env taskEnv, req *spockDiffRequest) (*apiTask, error) {
	task := diff.NewSpockDiffTask()
	task.ClusterName = env.cluster
	task.DBName = strings.TrimSpace(req.DBName)
	task.Nodes = env.nodes
	task.Output = strings.TrimSpace(req.Output)
	if task.Output == "" {
		task.Output = "json"
	}
	task.Ctx = env.ctx
	task.ClientRole = env.role
	task.StoreOptions = env.store
	if err := check(task); err != nil {
		return nil, err
	}
	return &apiTask{id: task.TaskID, run: func(ctx context.Context) error {
		task.Ctx = ctx
		return task.ExecuteTask()
	}}, nil
}

// newMtreeTask returns an mtree task with the options that every mtree
// request has.
func newMtreeTask(env taskEnv, mode string, req *mtreeClusterRequest) *mtree.MerkleTreeTask {
	task := mtree.NewMerkleTreeTask()
	task.ClusterName = env.cluster
	task.DBName = strings.TrimSpace(req.DBName)
	task.Nodes = env.nodes
	task.QuietMode = req.Quiet
	task.Mode = mode
	task.Ctx = env.ctx
	task.ClientRole = env.role
	task.TaskStore = env.store.TaskStore
	task.TaskStorePath = env.store.TaskStorePath
	return task
}

// newMtreeTableTask returns an mtree task for a request about one table, or an
// error if the request does not name the table.
func newMtreeTableTask(env taskEnv, mode string, req *mtreeTableRequest) (*mtree.MerkleTreeTask, error) {
	table, err := required("table", req.Table)
	if err != nil {
		return nil, err
	}
	task := newMtreeTask(env, mode, &req.mtreeClusterRequest)
	task.QualifiedTableName = table
	return task, nil
}

// startMtree gives task to the server. run does the work of the task.
func startMtree(task *mtree.MerkleTreeTask, run func() error) *apiTask {
	return &apiTask{id: task.TaskID, run: func(ctx context.Context) error {
		task.Ctx = ctx
		return run()
	}}
}

// startMtreeWithHold takes the tables of task before the API answers, so
// that a table that another ACE process works with gets 409 Conflict at once.
// The task releases the tables when it ends.
func startMtreeWithHold(task *mtree.MerkleTreeTask, run func() error) (*apiTask, error) {
	if err := task.HoldTables(); err != nil {
		if errors.Is(err, mtree.ErrInvalidTask) {
			return nil, err
		}
		return nil, fmt.Errorf("%w: %w", errHold, err)
	}
	started := startMtree(task, func() error {
		defer task.ReleaseTables()
		return run()
	})
	started.release = task.ReleaseTables
	return started, nil
}

// prepareMtreeInit returns the task that prepares the nodes for mtree.
func prepareMtreeInit(env taskEnv, req *mtreeClusterRequest) (*apiTask, error) {
	task := newMtreeTask(env, "init", req)
	return startMtree(task, task.MtreeInit), nil
}

// prepareMtreeTeardown returns the task that removes everything that mtree has
// on the nodes. With force it does not look for other mtree commands, so a
// request with force never gets 409 Conflict.
func prepareMtreeTeardown(env taskEnv, req *mtreeTeardownRequest) (*apiTask, error) {
	task := newMtreeTask(env, "teardown", &req.mtreeClusterRequest)
	task.Force = req.Force
	if task.Force {
		return startMtree(task, task.MtreeTeardown), nil
	}
	return startMtreeWithHold(task, task.MtreeTeardown)
}

// prepareMtreeTeardownTable returns the task that removes the tree of a table.
func prepareMtreeTeardownTable(env taskEnv, req *mtreeTableRequest) (*apiTask, error) {
	task, err := newMtreeTableTask(env, "teardown-table", req)
	if err != nil {
		return nil, err
	}
	return startMtreeWithHold(task, task.MtreeTeardownTable)
}

// prepareMtreeBuild returns the task that builds the tree of a table.
func prepareMtreeBuild(env taskEnv, req *mtreeBuildRequest) (*apiTask, error) {
	task, err := newMtreeTableTask(env, "build", &req.mtreeTableRequest)
	if err != nil {
		return nil, err
	}
	task.BlockSize = resolveMtreeBlockSize(req.BlockSize)
	task.MaxCpuRatio = resolveMtreeMaxCPURatio(req.MaxCPURatio)
	task.MaxConnections = req.MaxConnections
	task.OverrideBlockSize = req.OverrideBlockSize
	task.Analyse = req.Analyse
	task.WriteRanges = req.WriteRanges
	task.RangesFile = strings.TrimSpace(req.RangesFile)
	if err := check(task); err != nil {
		return nil, err
	}
	return startMtreeWithHold(task, task.BuildMtree)
}

// prepareMtreeUpdate returns the task that updates the tree of a table.
func prepareMtreeUpdate(env taskEnv, req *mtreeUpdateRequest) (*apiTask, error) {
	task, err := newMtreeTableTask(env, "update", &req.mtreeTableRequest)
	if err != nil {
		return nil, err
	}
	task.MaxCpuRatio = resolveMtreeMaxCPURatio(req.MaxCPURatio)
	task.MaxConnections = req.MaxConnections
	task.Rebalance = req.Rebalance
	if err := check(task); err != nil {
		return nil, err
	}
	return startMtreeWithHold(task, func() error { return task.UpdateMtree(true) })
}

// prepareMtreeDiff returns the task that compares a table by its trees.
func prepareMtreeDiff(env taskEnv, req *mtreeDiffRequest) (*apiTask, error) {
	task, err := newMtreeTableTask(env, "diff", &req.mtreeTableRequest)
	if err != nil {
		return nil, err
	}
	task.MaxCpuRatio = resolveMtreeMaxCPURatio(req.MaxCPURatio)
	task.MaxConnections = req.MaxConnections
	task.Output = strings.TrimSpace(req.Output)
	task.NoCDC = req.SkipUpdate
	if err := check(task); err != nil {
		return nil, err
	}
	return startMtreeWithHold(task, task.DiffMtree)
}

// resolveMtreeBlockSize returns the requested block size, or the default if it
// is not positive.
func resolveMtreeBlockSize(requested int) int {
	if requested > 0 {
		return requested
	}
	return config.DefaultBlockSize
}

// resolveMtreeMaxCPURatio returns the requested share of the CPUs, or the
// default if it is not positive.
func resolveMtreeMaxCPURatio(requested float64) float64 {
	if requested > 0 {
		return requested
	}
	return 0.5
}

func (s *APIServer) handleTaskStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		writeError(w, http.StatusMethodNotAllowed, "only GET is supported")
		return
	}

	if s.taskStore == nil {
		writeError(w, http.StatusInternalServerError, "task store unavailable")
		return
	}

	taskID := strings.TrimPrefix(r.URL.Path, "/api/v1/tasks/")
	taskID = strings.Trim(taskID, "/")
	if taskID == "" {
		writeError(w, http.StatusBadRequest, "task_id is required")
		return
	}

	rec, err := s.taskStore.Get(taskID)
	if errors.Is(err, taskstore.ErrNotFound) {
		writeError(w, http.StatusNotFound, "task not found")
		return
	}
	if err != nil {
		logger.Error("failed to fetch task %s: %v", taskID, err)
		writeError(w, http.StatusInternalServerError, "failed to fetch task status")
		return
	}

	resp := taskStatusResponse{
		TaskID:      rec.TaskID,
		TaskType:    rec.TaskType,
		Status:      rec.Status,
		Cluster:     rec.ClusterName,
		Schema:      rec.SchemaName,
		Table:       rec.TableName,
		Repset:      rec.RepsetName,
		TimeTaken:   rec.TimeTaken,
		TaskContext: rec.TaskContext,
	}
	if !rec.StartedAt.IsZero() {
		resp.StartedAt = rec.StartedAt.Format(time.RFC3339Nano)
	}
	if !rec.FinishedAt.IsZero() {
		resp.FinishedAt = rec.FinishedAt.Format(time.RFC3339Nano)
	}

	writeJSON(w, http.StatusOK, resp)
}
