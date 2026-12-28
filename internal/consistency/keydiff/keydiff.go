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

// Package keydiff finds the rows that differ between two nodes in one block
// of a table, after the block hashes of the two nodes did not match.
//
// Each node scans the block once and sends only the key and a short hash of
// every row. The keys and hashes of the node with fewer rows go into a map;
// the rows of the other node are read as a stream and checked against it. The
// full rows are then read by key, only for the keys that differ. The client
// compares bytes for equality only: it never orders key values and never
// converts them to Go types.
package keydiff

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/pgedge/ace/db/queries"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/types"
)

// defaultBatchSize is the number of keys in one row read.
const defaultBatchSize = 2000

// Querier runs a query. Use a *pgxpool.Pool: when the comparison fails, it
// cancels a key query that is not at its end, and pgx then closes the
// connection. A pool replaces it; a single connection or a transaction would
// be lost.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// Table describes the compared table.
type Table struct {
	Schema string
	Name   string
	// Key is the list of primary key columns, in the order of the
	// constraint.
	Key []string
	// Cols is the list of all columns, in the order of the diff report.
	Cols []string
	// ScanChildren tells that the table has inheritance children that the
	// primary key index of the parent does not cover. The row read then lets
	// the planner join the list of keys with the table in one pass, instead
	// of one lookup per key, which would scan such a child once for every
	// key.
	ScanChildren bool
	// NoCommitTS makes the row read return NULL as the commit timestamp and
	// the origin of every row. A server with track_commit_timestamp off
	// raises an error when a query asks for them.
	NoCommitTS bool
}

// Side is one node of the comparison.
type Side struct {
	Name string
	// Conn must not be nil.
	Conn Querier
	// CastTypes are the types of the columns on this node without their
	// type modifiers. The row read casts the key texts to them.
	CastTypes map[string]string
	// HashForm is the way this node computes the row hash. It must give
	// the same hash as the block hash of this node.
	HashForm queries.HashForm
	// Rows is the number of rows of the block on this node, from the block
	// hash. It is used only if RowsKnown is true.
	Rows      int64
	RowsKnown bool
	// KeyWidth is the average size of the key of one row, in bytes, from
	// the statistics of this node. 0 means it is not known.
	KeyWidth int64
	// OriginNames gives the name of a replication origin of this node by
	// its id. An origin without a name keeps its id.
	OriginNames map[string]string
}

// rowsOrUnknown returns Rows, or -1 if it is not known.
func (s Side) rowsOrUnknown() int64 {
	if !s.RowsKnown {
		return -1
	}
	return s.Rows
}

// Block is the part of the table that both nodes hashed.
type Block struct {
	// Range is the key range of the block. The key query of each node casts
	// its bounds to the cast types of that node.
	Range queries.KeyRange
	// Filter, if not empty, is added to the WHERE clause of the key query
	// as it is. It must not use parameters.
	Filter string
	// ReadFilter, if not empty, is added to the WHERE clause of the row read
	// by key. It must not use parameters.
	ReadFilter string
}

// Options limit one comparison.
type Options struct {
	// MaxMemory is the limit, in bytes, of the memory for the keys of the
	// block. 0 means no limit.
	MaxMemory int64
	// BatchSize is the number of keys in one row read. 0 means 2000. A row
	// read has at most 65535 key values, the limit of parameters of the
	// protocol, so a larger BatchSize is cut to fit.
	BatchSize int
}

// Kind is the kind of a differing row.
type Kind int

const (
	// KindOnly1 is a row that exists only on the first node.
	KindOnly1 Kind = iota + 1
	// KindOnly2 is a row that exists only on the second node.
	KindOnly2
	// KindChanged is a row that exists on both nodes with different values.
	KindChanged
)

// Entry is one differing row. Row1 and Hash1 are set for KindOnly1 and
// KindChanged, Row2 and Hash2 for KindOnly2 and KindChanged. Each row has
// the columns of the table and then its metadata under
// utils.RowMetadataKey: a map with commit_ts (a time.Time or nil) and
// node_origin (a string or nil). A column of the table can have one of these
// two names, so they must not be on the level of the columns. The value of a
// column of the table is the text that the output function of its type
// gives, as a string, or nil for NULL.
type Entry struct {
	Kind  Kind
	Row1  types.OrderedMap
	Row2  types.OrderedMap
	Hash1 RowHash
	Hash2 RowHash
}

// Sink receives the differing rows of one row read. Compare calls it once
// for each batch of keys that gives at least one entry, and does not keep
// the entries after the call. An error from the sink stops the comparison
// and is returned by Compare.
type Sink func(entries []Entry) error

// BlockSink returns a sink that writes the entries to out.
func BlockSink(out *utils.DiffBlockWriter) Sink {
	return func(entries []Entry) error {
		for _, e := range entries {
			var err error
			switch e.Kind {
			case KindOnly1:
				err = out.Add(utils.DiffKindNode1Only, e.Row1, nil, e.Hash1[:], nil)
			case KindOnly2:
				err = out.Add(utils.DiffKindNode2Only, nil, e.Row2, nil, e.Hash2[:])
			default:
				err = out.Add(utils.DiffKindChanged, e.Row1, e.Row2, e.Hash1[:], e.Hash2[:])
			}
			if err != nil {
				return err
			}
		}
		return nil
	}
}

// Result counts the rows that differ.
type Result struct {
	// Only1 and Only2 are the numbers of rows that exist only on the first
	// or only on the second node; Changed is the number of rows that exist
	// on both nodes with different values.
	Only1   int
	Only2   int
	Changed int
	// BuildNode is the name of the node whose keys went into the map.
	BuildNode string
	// DiffKeys is the number of keys that the key queries found different.
	// It can be more than the number of rows in the result if rows changed
	// during the comparison.
	DiffKeys int
}

// Count returns the number of differing rows, with a changed row counted
// once.
func (r Result) Count() int {
	return r.Only1 + r.Only2 + r.Changed
}

// Compare finds the rows of block that differ between the nodes s1 and s2
// and gives them to sink, one batch of the row read at a time. A
// *MemoryLimitError means that the keys of the block need more memory than
// Options.MaxMemory.
func Compare(ctx context.Context, t Table, b Block, s1, s2 Side, o Options, sink Sink) (Result, error) {
	if o.BatchSize <= 0 {
		o.BatchSize = defaultBatchSize
	}
	build, probe := s1, s2
	if s1.RowsKnown && s2.RowsKnown && s2.Rows < s1.Rows {
		build, probe = s2, s1
	}

	if err := checkEstimate(t, build, o); err != nil {
		return Result{}, err
	}

	mem := &memCounter{limit: o.MaxMemory}
	ids, err := runFindDiffKeys(ctx, t, b, build, probe, mem)
	if err != nil {
		var me *errMemory
		if errors.As(err, &me) {
			e := &MemoryLimitError{BuildNode: build.Name, BuildRows: build.rowsOrUnknown(), Used: me.used, Limit: o.MaxMemory}
			if !me.build {
				e.ProbeNode = probe.Name
			}
			return Result{}, e
		}
		return Result{}, err
	}
	res := Result{BuildNode: build.Name}
	res.DiffKeys = len(ids)
	if len(ids) == 0 {
		return res, nil
	}

	if err := compareKeys(ctx, t, b.ReadFilter, s1, s2, ids, o.BatchSize, &res, sink); err != nil {
		return Result{}, err
	}
	return res, nil
}

// CompareKeys reads the rows of the keys in texts on the nodes s1 and s2 and
// gives the rows that differ to sink, in the same way as a comparison of a
// block after its key queries. Each element of texts is the text of every
// key column of one key. A key must be in texts only once: the row read
// gives all rows of a key for each element, so a repeated key gives its
// differences again. A key that neither node has gives nothing. filter, if
// not empty, is added to the WHERE clause of the row read as it is.
func CompareKeys(ctx context.Context, t Table, filter string, s1, s2 Side, texts [][]string, o Options, sink Sink) (Result, error) {
	if o.BatchSize <= 0 {
		o.BatchSize = defaultBatchSize
	}
	ids := make([]string, len(texts))
	for i, key := range texts {
		if len(key) != len(t.Key) {
			return Result{}, fmt.Errorf("key %d has %d values, the table has %d key columns", i+1, len(key), len(t.Key))
		}
		parts := make([][]byte, len(key))
		for j := range key {
			parts[j] = []byte(key[j])
		}
		id, err := encodeKeyID(parts)
		if err != nil {
			return Result{}, err
		}
		ids[i] = id
	}
	res := Result{DiffKeys: len(ids)}
	if err := compareKeys(ctx, t, filter, s1, s2, ids, o.BatchSize, &res, sink); err != nil {
		return Result{}, err
	}
	return res, nil
}

// compareKeys reads the rows of the keys ids on both nodes, batchSize keys
// at a time, and gives the rows that differ to sink.
func compareKeys(ctx context.Context, t Table, filter string, s1, s2 Side, ids []string, batchSize int, res *Result, sink Sink) error {
	if m := maxReadKeys(len(t.Key)); batchSize > m {
		batchSize = m
	}
	var entries []Entry
	for start := 0; start < len(ids); start += batchSize {
		end := min(start+batchSize, len(ids))
		batch := ids[start:end]
		rows1, err := readRows(ctx, t, filter, s1, batch)
		if err != nil {
			return err
		}
		rows2, err := readRows(ctx, t, filter, s2, batch)
		if err != nil {
			return err
		}
		entries = classify(len(batch), rows1, rows2, entries[:0], res)
		if len(entries) == 0 {
			continue
		}
		if err := sink(entries); err != nil {
			return err
		}
		clear(entries)
	}
	return nil
}

// KeyWidth returns the average size of the primary key of one row of
// schema.table, in bytes: the sum of avg_width of the key columns in
// pg_stats. It returns 0 if a key column has no statistics.
//
// The result is only a lower bound of the size of the key ID, which holds
// the text of the key: avg_width is the size of the stored value, which is
// smaller than its text for most types (a uuid is 16 bytes stored and 36 as
// text, a bigint 8 and up to 20) and is measured after compression. So the
// check before the build stops only a block that is clearly too large; the
// memory counter during the comparison does not depend on it.
func KeyWidth(ctx context.Context, q Querier, schema, table string, key []string) (int64, error) {
	const query = `SELECT count(*), coalesce(sum(w), 0)::bigint FROM (
		SELECT attname, max(avg_width) AS w FROM pg_catalog.pg_stats
		WHERE schemaname = $1 AND tablename = $2 AND attname = ANY($3::text[])
		GROUP BY attname) AS s`
	rows, err := q.Query(ctx, query, schema, table, key)
	if err != nil {
		return 0, fmt.Errorf("failed to read key statistics of %s.%s: %w", schema, table, err)
	}
	defer rows.Close()
	var cols, width int64
	if rows.Next() {
		if err := rows.Scan(&cols, &width); err != nil {
			return 0, fmt.Errorf("failed to read key statistics of %s.%s: %w", schema, table, err)
		}
	}
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("failed to read key statistics of %s.%s: %w", schema, table, err)
	}
	if cols < int64(len(key)) {
		return 0, nil
	}
	return width, nil
}

// HasInheritanceChildren reports whether schema.table is a plain table with
// inheritance children. The primary key index of such a table does not cover
// its children, so Table.ScanChildren should be set. The partitions of a
// partitioned table do not count: each of them has the index.
func HasInheritanceChildren(ctx context.Context, q Querier, schema, table string) (bool, error) {
	const query = `SELECT EXISTS (
		SELECT 1 FROM pg_catalog.pg_inherits i
		JOIN pg_catalog.pg_class p ON p.oid = i.inhparent
		JOIN pg_catalog.pg_namespace n ON n.oid = p.relnamespace
		WHERE n.nspname = $1 AND p.relname = $2 AND p.relkind <> 'p')`
	rows, err := q.Query(ctx, query, schema, table)
	if err != nil {
		return false, fmt.Errorf("failed to read the inheritance children of %s.%s: %w", schema, table, err)
	}
	defer rows.Close()
	var has bool
	if rows.Next() {
		if err := rows.Scan(&has); err != nil {
			return false, fmt.Errorf("failed to read the inheritance children of %s.%s: %w", schema, table, err)
		}
	}
	if err := rows.Err(); err != nil {
		return false, fmt.Errorf("failed to read the inheritance children of %s.%s: %w", schema, table, err)
	}
	return has, nil
}

// checkEstimate stops the comparison before the build side is read if the
// statistics say that its keys need more memory than the limit.
func checkEstimate(t Table, build Side, o Options) error {
	if o.MaxMemory <= 0 || !build.RowsKnown || build.Rows <= 0 || build.KeyWidth <= 0 {
		return nil
	}
	// One length byte for each key column is the usual size of the length
	// prefix of a key ID.
	perRow := build.KeyWidth + int64(len(t.Key)) + rowHashSize + entryOverhead
	est := build.Rows * perRow
	if est <= o.MaxMemory {
		return nil
	}
	return &MemoryLimitError{BuildNode: build.Name, BuildRows: build.Rows, Used: est, Limit: o.MaxMemory, Estimated: true}
}

// runFindDiffKeys runs the key query of block b on both sides and finds the
// differing keys. A build side that is known to have no rows is not queried.
func runFindDiffKeys(ctx context.Context, t Table, b Block, build, probe Side, mem *memCounter) ([]string, error) {
	var buildSrc keySource
	if !build.RowsKnown || build.Rows != 0 {
		src, err := openKeySource(ctx, t, b, build)
		if err != nil {
			return nil, err
		}
		defer src.close()
		buildSrc = src
	}
	probeSrc, err := openKeySource(ctx, t, b, probe)
	if err != nil {
		return nil, err
	}
	defer probeSrc.close()

	// A key query is sent on the first call of Next, so the probe query
	// starts only when the whole build side is in the map, and its
	// connection is not busy while the build side is read.
	return findDiffKeys(buildSrc, probeSrc, mem)
}

// keyRows reads the rows of a key query.
type keyRows struct {
	ctx    context.Context
	cancel context.CancelFunc
	conn   Querier
	query  string
	args   []any
	t      Table
	side   string

	rows  pgx.Rows
	cur   keyRow
	texts [][]byte
	err   error
	done  bool
	// complete is true when all rows of the query were read.
	complete bool
}

// openKeySource returns the rows of the key query of side s. The query is
// sent on the first call of Next. It runs under its own context, so that it
// can be cancelled alone.
func openKeySource(ctx context.Context, t Table, b Block, s Side) (*keyRows, error) {
	if s.Conn == nil {
		return nil, fmt.Errorf("no connection for node %s", s.Name)
	}
	where, args, err := queries.BlockWhere(t.Key, s.CastTypes, b.Range, b.Filter)
	if err != nil {
		return nil, fmt.Errorf("the key range on node %s: %w", s.Name, err)
	}
	query, err := t.keyQuery(where, s.HashForm)
	if err != nil {
		return nil, err
	}
	qctx, cancel := context.WithCancel(ctx)
	return &keyRows{ctx: qctx, cancel: cancel, conn: s.Conn, query: query, args: args, t: t, side: s.Name,
		texts: make([][]byte, len(t.Key))}, nil
}

// Next reads the next row of the key query and sends the query first if it
// was not sent yet. It returns false after the last row or on an error; Err
// then returns the error, and complete is true only if all rows were read.
func (k *keyRows) Next() bool {
	if k.done {
		return false
	}
	if k.rows == nil {
		qargs := make([]any, 0, len(k.args)+1)
		qargs = append(qargs, k.t.keyQueryFormats())
		qargs = append(qargs, k.args...)
		rows, err := k.conn.Query(k.ctx, k.query, qargs...) // nosemgrep
		if err != nil {
			k.err = fmt.Errorf("key query failed on node %s: %w", k.side, err)
			k.done = true
			return false
		}
		k.rows = rows
	}
	if !k.rows.Next() {
		k.done = true
		if err := k.rows.Err(); err != nil {
			k.err = fmt.Errorf("key query failed on node %s: %w", k.side, err)
		} else {
			k.complete = true
		}
		return false
	}
	raw := k.rows.RawValues()
	n := len(k.t.Key)
	if len(raw) != n+1 {
		k.err = fmt.Errorf("key query on node %s returned %d columns, want %d", k.side, len(raw), n+1)
		k.done = true
		return false
	}
	for i := 0; i < n; i++ {
		k.texts[i] = raw[i]
	}
	id, err := encodeKeyID(k.texts)
	if err != nil {
		k.err = fmt.Errorf("key query on node %s: %w", k.side, err)
		k.done = true
		return false
	}
	h := raw[n]
	if len(h) != rowHashSize {
		k.err = fmt.Errorf("key query on node %s returned a row hash of %d bytes, want %d", k.side, len(h), rowHashSize)
		k.done = true
		return false
	}
	k.cur.id = id
	copy(k.cur.hash[:], h)
	return true
}

func (k *keyRows) Row() keyRow { return k.cur }

func (k *keyRows) Err() error { return k.err }

// close ends the query. If the rows were not all read, the query is
// cancelled on the server first, so that closing it does not read the rest
// of the block. The cancel closes the connection.
func (k *keyRows) close() {
	if k.rows != nil {
		if !k.complete {
			k.cancel()
		}
		k.rows.Close()
	}
	k.cancel()
}

// readRow is one row of the row read.
type readRow struct {
	hash RowHash
	row  types.OrderedMap
}

// readRows reads the full rows for the keys ids on one node. The result is
// indexed by the position of the key in ids. A key can have no row (the row
// was deleted, or its key now prints in another way) or more than one row (an
// inheritance tree).
//
// The values are taken from the result as raw bytes: the columns of the
// table come in the text format, so each value is the output of its type,
// and the client keeps it as it is. A NULL is nil, which is not the same as
// an empty string.
func readRows(ctx context.Context, t Table, filter string, s Side, ids []string) ([][]readRow, error) {
	query, err := t.ReadQuery(s.CastTypes, filter, len(ids), s.HashForm)
	if err != nil {
		return nil, err
	}
	n := len(t.Key)
	args := make([]any, 0, n*len(ids)+1)
	args = append(args, t.readFormats())
	for _, id := range ids {
		texts, err := decodeKeyID(id, n)
		if err != nil {
			return nil, err
		}
		for _, text := range texts {
			args = append(args, text)
		}
	}

	rows, err := s.Conn.Query(ctx, query, args...) // nosemgrep
	if err != nil {
		return nil, fmt.Errorf("row read by key failed on node %s: %w", s.Name, err)
	}
	defer rows.Close()

	want := readServiceCols + len(t.Cols)
	out := make([][]readRow, len(ids))
	for rows.Next() {
		raw := rows.RawValues()
		if len(raw) != want {
			return nil, fmt.Errorf("row read by key on node %s returned %d columns, want %d", s.Name, len(raw), want)
		}
		if len(raw[0]) != 8 {
			return nil, fmt.Errorf("row read by key on node %s returned a bad key position", s.Name)
		}
		pos := int64(binary.BigEndian.Uint64(raw[0]))
		if pos < 1 || pos > int64(len(ids)) {
			return nil, fmt.Errorf("row read by key on node %s returned a bad key position %d", s.Name, pos)
		}
		if len(raw[1]) != rowHashSize {
			return nil, fmt.Errorf("row read by key on node %s returned a bad row hash", s.Name)
		}
		commitTS, err := decodeCommitTS(raw[2])
		if err != nil {
			return nil, fmt.Errorf("row read by key on node %s: commit timestamp: %w", s.Name, err)
		}
		var origin any
		if raw[3] != nil {
			origin = string(raw[3])
		}

		var r readRow
		copy(r.hash[:], raw[1])
		r.row = make(types.OrderedMap, 0, len(t.Cols)+1)
		for i, c := range t.Cols {
			var v any
			if b := raw[readServiceCols+i]; b != nil {
				v = string(b)
			}
			r.row = append(r.row, types.KVPair{Key: c, Value: v})
		}
		r.row = append(r.row, types.KVPair{Key: utils.RowMetadataKey, Value: map[string]any{
			"commit_ts":   commitTS,
			"node_origin": utils.TranslateNodeOrigin(origin, s.OriginNames),
		}})
		out[pos-1] = append(out[pos-1], r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("row read by key failed on node %s: %w", s.Name, err)
	}
	return out, nil
}

// pgEpochMicros is the PostgreSQL epoch, 2000-01-01 00:00:00 UTC, in
// microseconds since the Unix epoch.
const pgEpochMicros = 946684800 * 1000000

// decodeCommitTS decodes a commit timestamp in the binary format: the
// microseconds since the PostgreSQL epoch, as a big-endian int64. It returns
// nil for a NULL, which a row without a known commit timestamp has, and for
// an infinite timestamp.
func decodeCommitTS(raw []byte) (any, error) {
	if raw == nil {
		return nil, nil
	}
	if len(raw) != 8 {
		return nil, fmt.Errorf("%d bytes, want 8", len(raw))
	}
	v := int64(binary.BigEndian.Uint64(raw))
	if v == math.MaxInt64 || v == math.MinInt64 {
		return nil, nil
	}
	return time.UnixMicro(v + pgEpochMicros).UTC(), nil
}

// classify appends the differing rows of one batch to entries and counts
// them in res. For each key, the rows with the same hash on both nodes
// cancel out. Of the rows left, as many as possible are paired as changed
// rows, and the rest exist on one node only. A key whose rows all cancel out
// (the row changed back, or was deleted on both nodes, during the
// comparison) adds nothing.
func classify(n int, rows1, rows2 [][]readRow, entries []Entry, res *Result) []Entry {
	for i := 0; i < n; i++ {
		left1, left2 := cancelEqual(rows1[i], rows2[i])
		for len(left1) > 0 && len(left2) > 0 {
			entries = append(entries, Entry{Kind: KindChanged, Row1: left1[0].row, Row2: left2[0].row,
				Hash1: left1[0].hash, Hash2: left2[0].hash})
			res.Changed++
			left1, left2 = left1[1:], left2[1:]
		}
		for _, r := range left1 {
			entries = append(entries, Entry{Kind: KindOnly1, Row1: r.row, Hash1: r.hash})
			res.Only1++
		}
		for _, r := range left2 {
			entries = append(entries, Entry{Kind: KindOnly2, Row2: r.row, Hash2: r.hash})
			res.Only2++
		}
	}
	return entries
}

// cancelEqual removes the pairs of rows with the same hash from a and b.
func cancelEqual(a, b []readRow) ([]readRow, []readRow) {
	if len(a) == 0 || len(b) == 0 {
		return a, b
	}
	used := make([]bool, len(b))
	var left1 []readRow
	for _, ra := range a {
		matched := false
		for j, rb := range b {
			if !used[j] && rb.hash == ra.hash {
				used[j] = true
				matched = true
				break
			}
		}
		if !matched {
			left1 = append(left1, ra)
		}
	}
	var left2 []readRow
	for j, rb := range b {
		if !used[j] {
			left2 = append(left2, rb)
		}
	}
	return left1, left2
}
