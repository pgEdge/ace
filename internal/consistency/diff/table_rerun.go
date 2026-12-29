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

package diff

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/internal/consistency/keydiff"
	auth "github.com/pgedge/ace/internal/infra/db"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/logger"
	"github.com/pgedge/ace/pkg/types"
)

// RerunOptions are the options of table-rerun.
//
// The names in the tags are the names of the options in the HTTP API. The flag
// of the command line is the same name with dashes.
type RerunOptions struct {
	DBName string `json:"dbname"`
	// DiffFile is the result directory of the earlier diff, or the JSON report
	// next to it.
	DiffFile string `json:"diff_file"`
	// RunTimeout limits the whole rerun, in seconds. nil means the value from
	// ace.yaml; 0 means no limit.
	RunTimeout *int `json:"run_timeout"`
	// Output is the report to write next to the new result: none, json or
	// html.
	Output    string `json:"output"`
	QuietMode bool   `json:"quiet"`
}

// NewRerunTask returns a task that checks the differences of an earlier diff
// again, with a new task ID and the options opts. The table and the nodes come
// from the result of that diff when the task runs.
func NewRerunTask(opts RerunOptions) *TableDiffTask {
	task := NewTableDiffTask()
	task.Mode = "rerun"
	task.DBName = strings.TrimSpace(opts.DBName)
	task.DiffFilePath = strings.TrimSpace(opts.DiffFile)
	task.RunTimeout = opts.RunTimeout
	task.Output = opts.Output
	task.QuietMode = opts.QuietMode
	return task
}

// CheckRerunOptions checks the options of a rerun with the configuration cfg,
// and takes the values that the task does not set from cfg. It does not read
// a file or connect to a node.
func (t *TableDiffTask) CheckRerunOptions(cfg *config.Config) error {
	if err := t.normalizeOutput(); err != nil {
		return err
	}
	if _, _, err := t.timeLimits(cfg); err != nil {
		return err
	}
	return t.checkHTMLLimits(cfg)
}

// ExecuteRerunTask checks the differences of an earlier diff again. It
// reads the key texts of the entries from the result directory of the diff,
// reads the rows of these keys again on the nodes of each pair, compares
// them by row hash, and writes the rows that still differ as a new result
// directory in the same format. The rows are read with the filter that the
// manifest of the diff gives, so the rerun sees the rows that the diff saw:
// a row outside the filter on one node is still missing there. DiffFilePath
// is the result directory of the earlier diff, or the JSON report next to
// it; after the run it is the new result directory, or empty if no
// difference is left. Output names the report to write next to the new
// result.
func (t *TableDiffTask) ExecuteRerunTask() error {
	startTime := time.Now()

	if err := t.CheckRerunOptions(config.Get()); err != nil {
		return err
	}

	stored, err := CheckDiffFileFormat(t.DiffFilePath, t)
	if err != nil {
		return err
	}
	logger.Info("Successfully loaded and validated diff result: %s", stored.Dir)

	if err := t.selectNodes("table-rerun"); err != nil {
		return err
	}

	keyOfDiff := slices.Clone(t.Key)
	if err := t.RunChecks(true); err != nil {
		return fmt.Errorf("pre-run checks failed for rerun: %w", err)
	}
	// The entries name rows by the key of the diff, so the table must still
	// have this key.
	if !slices.Equal(t.Key, keyOfDiff) {
		return fmt.Errorf("diff result %s was made with the primary key (%s), but %s has the primary key (%s)",
			stored.Dir, strings.Join(keyOfDiff, ", "), t.QualifiedTableName, strings.Join(t.Key, ", "))
	}
	// The row hashes of the entries must be comparable with the row hashes
	// that the rerun reads.
	if m := stored.Manifest; m.HashVersion != queries.CurrentHashVersion || m.HashEncoding != t.hashBasis {
		return fmt.Errorf("diff result %s was made with hash version %d and basis encoding %q, but this run uses hash version %d and basis encoding %q; run the diff again",
			stored.Dir, m.HashVersion, m.HashEncoding, queries.CurrentHashVersion, t.hashBasis)
	}

	ctx := t.Ctx
	if ctx == nil {
		ctx = context.Background()
	}

	pools := make(map[string]*pgxpool.Pool)
	for _, nodeInfo := range t.ClusterNodes {
		name := nodeInfo.Name
		pool, err := auth.GetClusterNodeConnection(ctx, nodeInfo, t.connOpts())
		if err != nil {
			for _, p := range pools {
				p.Close()
			}
			return fmt.Errorf("failed to connect to node %s: %w", name, err)
		}
		pools[name] = pool
	}
	t.Pools = pools
	defer func() {
		for _, p := range t.Pools {
			p.Close()
		}
	}()

	summary := stored.Manifest.Summary
	// The rerun applies the filter of the diff again.
	commitTSTracked, err := keydiff.CommitTSTracked(ctx, pools, summary.Until, summary.AgainstOrigin)
	if err != nil {
		return fmt.Errorf("diff result %s: %w", stored.Dir, err)
	}

	if err := t.loadNodeOriginNames(); err != nil {
		logger.Warn("table-diff rerun: unable to load node origin names; using raw node_origin values: %v", err)
	}

	tbl := keydiff.Table{Schema: t.Schema, Name: t.Table, Key: t.Key, Cols: t.Cols, NoCommitTS: !commitTSTracked}

	summary.CommitTSTracked = &commitTSTracked
	summary.DiffRowsCount = make(map[string]int)
	summary.TotalRowsChecked = 0
	summary.MismatchedRangesCount = 0
	t.DiffResult = types.DiffOutput{FormatVersion: types.DiffFormatVersion, Summary: summary}
	if t.BaseTable == "" {
		t.BaseTable = t.Table
	}

	t.result = utils.NewDiffResultWriter(t.Schema, t.BaseTable, t.Key)
	defer t.result.Abort()

	checked := 0
	for _, mp := range stored.Manifest.Pairs {
		n, err := t.rerunPair(ctx, tbl, stored, mp)
		if err != nil {
			return err
		}
		checked += n
	}
	logger.Info("Checked %d rows with differences in the original result again.", checked)

	endTime := time.Now()
	t.DiffResult.Summary.EndTime = endTime.Format(time.RFC3339)
	t.DiffResult.Summary.TimeTaken = endTime.Sub(startTime).String()

	t.DiffFilePath = ""
	t.DiffResultDir = ""
	paths, err := t.result.Finish(ctx, t.resultManifest(), utils.DiffReportOptions{
		Format:             t.Output,
		MaxHTMLRows:        t.MaxHTMLRows,
		MaxHTMLValueLength: t.MaxHTMLValueLength,
	})
	if err != nil {
		return err
	}
	if paths.Dir == "" {
		logger.Info("%s All previously reported differences have been resolved.", utils.CheckMark)
		return nil
	}
	t.DiffFilePath = paths.Dir
	t.DiffResultDir = paths.Dir
	return nil
}

// rerunPair checks the entries of one pair again, one block file at a time,
// and writes the rows that still differ into a block file with the same
// number. It returns the number of entries it checked. The row read applies
// the effective filter of the manifest: the table filter, and the conditions
// on the origin and the commit timestamp of the rows.
func (t *TableDiffTask) rerunPair(ctx context.Context, tbl keydiff.Table, stored *utils.StoredDiff, mp utils.DiffResultPair) (int, error) {
	side := func(node string) (keydiff.Side, error) {
		pool, ok := t.Pools[node]
		if !ok {
			return keydiff.Side{}, fmt.Errorf("no connection to node %s of the pair %s", node, mp.Pair)
		}
		castTypes, err := t.nodeCastTypes(node)
		if err != nil {
			return keydiff.Side{}, err
		}
		return keydiff.Side{Name: node, Conn: pool, CastTypes: castTypes, HashForm: t.hashForms[node],
			OriginNames: t.NodeOriginNames[node]}, nil
	}
	s1, err := side(mp.Node1)
	if err != nil {
		return 0, err
	}
	s2, err := side(mp.Node2)
	if err != nil {
		return 0, err
	}

	files, err := stored.BlockFiles(mp)
	if err != nil {
		return 0, err
	}
	checked := 0
	for seq, file := range files {
		var keys [][]string
		err := utils.ReadDiffBlock(file, func(e *utils.DiffEntryLine) error {
			raw := e.Row1
			if len(raw) == 0 {
				raw = e.Row2
			}
			var row types.OrderedMap
			if err := row.UnmarshalJSON(raw); err != nil {
				return fmt.Errorf("%s: %w", file, err)
			}
			key := make([]string, len(t.Key))
			for i, col := range t.Key {
				v, _ := row.Get(col)
				s, ok := v.(string)
				if !ok {
					return fmt.Errorf("%s: the key column %s of an entry is not text", file, col)
				}
				key[i] = s
			}
			keys = append(keys, key)
			return nil
		})
		if err != nil {
			return 0, err
		}
		checked += len(keys)

		out := t.result.OpenBlock(mp.Pair, mp.Node1, mp.Node2, 0, seq)
		res, err := keydiff.CompareKeys(ctx, tbl, stored.Manifest.Summary.EffectiveFilter, s1, s2, keys, keydiff.Options{},
			keydiff.BlockSink(out))
		if cerr := out.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return 0, fmt.Errorf("check the rows of %s again: %w", mp.Pair, err)
		}
		if n := res.Count(); n > 0 {
			t.DiffResult.Summary.DiffRowsCount[mp.Pair] += n
		}
	}
	return checked, nil
}

// CheckDiffFileFormat opens the result directory of an earlier diff and
// takes the table, the nodes, the key and the settings of the run from its
// manifest. It refuses a result of another row format version.
func CheckDiffFileFormat(filePath string, task *TableDiffTask) (*utils.StoredDiff, error) {
	if filePath == "" {
		return nil, fmt.Errorf("a diff file path must be provided for rerun mode via --rerun-from")
	}
	stored, err := utils.OpenDiffResult(filePath)
	if err != nil {
		return nil, err
	}
	m := stored.Manifest
	if err := types.CheckFormatVersion(m.RowFormatVersion); err != nil {
		return nil, fmt.Errorf("diff result %s: %w", stored.Dir, err)
	}

	summary := m.Summary
	if summary.Schema == "" || summary.Table == "" || len(summary.Nodes) == 0 || len(m.PrimaryKey) == 0 {
		return nil, fmt.Errorf("diff result %s is missing essential summary information (schema, table, nodes, primaryKey)", stored.Dir)
	}

	task.Schema = summary.Schema
	task.Table = summary.Table
	task.QualifiedTableName = fmt.Sprintf("%s.%s", task.Schema, task.Table)
	task.Nodes = strings.Join(summary.Nodes, ",")
	task.Key = m.PrimaryKey
	task.SimplePrimaryKey = len(task.Key) == 1

	// Inherit settings from the original run
	task.BlockSize = summary.BlockSize
	task.ConcurrencyFactor = summary.ConcurrencyFactor
	task.CompareUnitSize = summary.CompareUnitSize

	return stored, nil
}
