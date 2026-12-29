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

package repair

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/pgedge/ace/db/queries"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/logger"
)

type staleRepairSkipEntry struct {
	Timestamp       string             `json:"timestamp"`
	Table           string             `json:"table"`
	Node            string             `json:"node"`
	Operation       string             `json:"operation"`
	Action          staleActionSummary `json:"action"`
	Rule            string             `json:"rule"`
	DiffType        string             `json:"diff_type"`
	Reason          string             `json:"reason"`
	DiffCommitTS    string             `json:"diff_commit_ts,omitempty"`
	DiffCommitTSRaw string             `json:"diff_commit_ts_raw,omitempty"`
	CurrentCommitTS string             `json:"current_commit_ts,omitempty"`
	PK              map[string]any     `json:"pk"`
	Row             map[string]any     `json:"row"`
}

type staleSkipLogger struct {
	file  *os.File
	path  string
	first bool
}

// dropStale returns ops without the row operations whose stale check fails:
// the row on the node is newer than the row that the diff saw. It marks them
// and writes them to the log of skipped rows.
func (t *TableRepairTask) dropStale(tx pgx.Tx, node string, ops []*rowOp, colTypes map[string]string) ([]*rowOp, error) {
	var checked []*rowOp
	for _, op := range ops {
		if op.stale != nil {
			checked = append(checked, op)
		}
	}
	if len(checked) == 0 {
		return ops, nil
	}
	current, err := t.fetchCommitTimestamps(tx, node, colTypes, checked)
	if err != nil {
		return nil, err
	}

	for _, op := range checked {
		currentTS, ok := current[op.key]
		if !ok {
			continue
		}
		diffTS, diffErr := parseCommitTimestamp(op.stale.diffCommitTS)
		reason := ""
		if diffErr != nil {
			reason = "invalid_diff_commit_ts"
		} else if diffTS == nil {
			reason = "missing_diff_commit_ts"
		} else if currentTS.After(*diffTS) {
			reason = "target_row_newer_than_diff"
		}
		if reason == "" {
			continue
		}

		diffTSRaw := ""
		if diffErr != nil {
			diffTSRaw = fmt.Sprint(op.stale.diffCommitTS)
		}
		t.logStaleSkip(staleRepairSkipEntry{
			Timestamp:       time.Now().Format(time.RFC3339Nano),
			Table:           t.QualifiedTableName,
			Node:            node,
			Operation:       op.kind,
			Action:          op.stale.action,
			Rule:            op.rule,
			DiffType:        op.stale.diffType,
			Reason:          reason,
			DiffCommitTS:    formatCommitTimestamp(diffTS),
			DiffCommitTSRaw: diffTSRaw,
			CurrentCommitTS: formatCommitTimestamp(&currentTS),
			PK:              t.keyOf(op.row),
			Row:             op.row,
		})
		op.state = opStale
	}
	return slices.DeleteFunc(slices.Clone(ops), func(op *rowOp) bool { return op.state == opStale }), nil
}

// fetchCommitTimestamps reads the current commit timestamp of the rows on a
// node, by row key. A row is found by its key, as in the diff: the key of the
// row must be equal to the key value and both must have the same text,
// value::text. A row that is gone, or whose commit timestamp is not known,
// has no entry in the result.
//
// The keys are a VALUES list. Each key column of each key is the key text in
// a parameter written as $n::type, which the server reads with the input
// function of the type. A cast from text (k::type over a text[]) must not be
// used: a type can have its own cast from text, which takes the place of the
// input function.
func (t *TableRepairTask) fetchCommitTimestamps(tx pgx.Tx, nodeName string, castTypes map[string]string, ops []*rowOp) (map[string]time.Time, error) {
	results := make(map[string]time.Time)
	n := len(t.Key)
	types := make([]string, n)
	keyCols := make([]string, 0, n)
	conds := make([]string, 0, 2*n)
	for i, col := range t.Key {
		typ := castTypes[col]
		if typ == "" {
			return nil, fmt.Errorf("stale check on %s: no type for primary key column %s", nodeName, col)
		}
		types[i] = typ
		keyCols = append(keyCols, fmt.Sprintf("k%d", i+1))
		ident := pgx.Identifier{col}.Sanitize()
		conds = append(conds,
			fmt.Sprintf("t.%s = k.k%d", ident, i+1),
			queries.KeyMatchCond("t", col, fmt.Sprintf("k.k%d", i+1)))
	}

	// Each key column of each key is a parameter, and a query can have at
	// most 65535.
	batchSize := min(1000, 65535/max(n, 1))
	for batch := range slices.Chunk(ops, batchSize) {
		args := make([]any, 0, n*len(batch))
		vals := make([]string, len(batch))
		for j, op := range batch {
			var v strings.Builder
			fmt.Fprintf(&v, "(%d", j+1)
			for i, col := range t.Key {
				text, ok := valueText(op.row[col])
				if !ok {
					return nil, fmt.Errorf("stale check on %s: primary key column %s of row %s is NULL", nodeName, col, op.key)
				}
				args = append(args, text)
				fmt.Fprintf(&v, ", $%d::%s", len(args), types[i])
			}
			v.WriteString(")")
			vals[j] = v.String()
		}
		query := fmt.Sprintf("SELECT k.pos::bigint, pg_xact_commit_timestamp(t.xmin) "+
			"FROM (VALUES %s) AS k(pos, %s) JOIN ONLY %s AS t ON %s",
			strings.Join(vals, ", "), strings.Join(keyCols, ", "),
			pgx.Identifier{t.Schema, t.Table}.Sanitize(), strings.Join(conds, " AND "))
		res, err := tx.Query(t.Ctx, query, args...) // nosemgrep
		if err != nil {
			return nil, fmt.Errorf("query current commit timestamp on %s: %w", nodeName, err)
		}
		for res.Next() {
			var pos int64
			var ts pgtype.Timestamptz
			if err := res.Scan(&pos, &ts); err != nil {
				res.Close()
				return nil, fmt.Errorf("read commit timestamp result: %w", err)
			}
			if pos < 1 || pos > int64(len(batch)) {
				res.Close()
				return nil, fmt.Errorf("commit timestamp result has a bad key position %d", pos)
			}
			if ts.Valid && ts.InfinityModifier == pgtype.Finite {
				results[batch[pos-1].key] = ts.Time
			}
		}
		res.Close()
		if err := res.Err(); err != nil {
			return nil, fmt.Errorf("iterate commit timestamp results: %w", err)
		}
	}
	return results, nil
}

// parseCommitTimestamp returns the commit timestamp of a row of the diff
// result, or nil if the row has none. The diff writes it in the RFC 3339
// format.
func parseCommitTimestamp(raw any) (*time.Time, error) {
	if raw == nil {
		return nil, nil
	}
	text, ok := raw.(string)
	if !ok {
		return nil, fmt.Errorf("unsupported commit timestamp type %T", raw)
	}
	ts, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		return nil, fmt.Errorf("parse commit timestamp %q: %w", text, err)
	}
	return &ts, nil
}

func formatCommitTimestamp(ts *time.Time) string {
	if ts == nil {
		return ""
	}
	return ts.Format(time.RFC3339Nano)
}

func (t *TableRepairTask) logStaleSkip(entry staleRepairSkipEntry) {
	if t.staleSkipLog == nil {
		t.staleSkipLog = &staleSkipLogger{first: true}
	}
	if err := t.staleSkipLog.write(entry); err != nil {
		logger.Warn("table-repair: failed to write stale skip log: %v", err)
	}
}

func (t *TableRepairTask) closeStaleSkipLog() {
	if t.staleSkipLog == nil {
		return
	}
	if err := t.staleSkipLog.close(); err != nil {
		logger.Warn("table-repair: failed to close stale skip log: %v", err)
	}
}

func (l *staleSkipLogger) write(entry staleRepairSkipEntry) error {
	if err := l.ensureOpen(); err != nil {
		return err
	}
	data, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("marshal stale skip entry: %w", err)
	}
	if l.first {
		l.first = false
	} else {
		if _, err := l.file.WriteString(",\n"); err != nil {
			return fmt.Errorf("write stale skip separator: %w", err)
		}
	}
	if _, err := l.file.Write(data); err != nil {
		return fmt.Errorf("write stale skip entry: %w", err)
	}
	return nil
}

func (l *staleSkipLogger) ensureOpen() error {
	if l.file != nil {
		return nil
	}
	now := time.Now()
	reportDir := filepath.Join("reports", now.Format("2006-01-02"))
	if err := utils.MkdirAllSecure(reportDir); err != nil {
		return fmt.Errorf("create stale skip log directory %s: %w", reportDir, err)
	}
	fileName := fmt.Sprintf("stale_repair_skips_%s.json", now.Format("150405")+fmt.Sprintf(".%03d", now.Nanosecond()/1e6))
	path := filepath.Join(reportDir, fileName)
	file, err := utils.CreateFileSecure(path)
	if err != nil {
		return fmt.Errorf("create stale skip log file %s: %w", path, err)
	}
	if _, err := file.WriteString("[\n"); err != nil {
		file.Close()
		return fmt.Errorf("write stale skip log header: %w", err)
	}
	l.file = file
	l.path = path
	l.first = true
	return nil
}

func (l *staleSkipLogger) close() error {
	if l.file == nil {
		return nil
	}
	if _, err := l.file.WriteString("\n]\n"); err != nil {
		l.file.Close()
		return fmt.Errorf("write stale skip log footer: %w", err)
	}
	if err := l.file.Close(); err != nil {
		return fmt.Errorf("close stale skip log file: %w", err)
	}
	logger.Info("Wrote stale repair skip log to %s", l.path)
	l.file = nil
	return nil
}
