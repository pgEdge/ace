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

package integration

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/internal/consistency/mtree"
	"github.com/pgedge/ace/internal/infra/cdc"
	"github.com/pgedge/ace/pkg/config"
	"github.com/stretchr/testify/require"
)

// The tests in this file check how CDC finds the leaf of a changed key: the
// leaf with the largest range_start that is not greater than the key, found
// with one probe of the leaf index. The first two tests build tree tables
// by hand in a transaction that is rolled back, so they leave nothing behind
// on the node.

const leafLookupSchema = "ace_leaf_lookup_test"

// scratchTx begins a transaction on n1 for objects that only this test sees.
// Spock must not replicate them to other nodes.
func scratchTx(t *testing.T, ctx context.Context, pool *pgxpool.Pool) pgx.Tx {
	t.Helper()
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	_, err = tx.Exec(ctx, `SELECT set_config('spock.enable_ddl_replication', 'off', true),
		set_config('spock.include_ddl_repset', 'off', true)`)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, "CREATE SCHEMA "+leafLookupSchema) // nosemgrep
	require.NoError(t, err)
	return tx
}

// noDDLReplicationPool opens a pool to n1 whose sessions do not let Spock
// replicate DDL, as ACE connections do, for DDL that is committed.
func noDDLReplicationPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	cfg := pgCluster.Node1Pool.Config().Copy()
	if cfg.ConnConfig.RuntimeParams == nil {
		cfg.ConnConfig.RuntimeParams = map[string]string{}
	}
	cfg.ConnConfig.RuntimeParams["spock.enable_ddl_replication"] = "off"
	cfg.ConnConfig.RuntimeParams["spock.include_ddl_repset"] = "off"
	cfg.MaxConns = 4
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

type leafRow struct {
	pos        int64
	start, end string // SQL literals; "NULL" for no bound
}

// insertLeaves adds the leaves to the tree table mtreeTable in tx.
func insertLeaves(t *testing.T, ctx context.Context, tx pgx.Tx, mtreeTable string, leaves []leafRow) {
	t.Helper()
	for _, l := range leaves {
		_, err := tx.Exec(ctx, fmt.Sprintf( // nosemgrep
			`INSERT INTO %s (node_level, node_position, range_start, range_end) VALUES (0, $1, %s, %s)`,
			mtreeTable, l.start, l.end), l.pos)
		require.NoError(t, err)
	}
}

type leafCounters struct {
	dirty            bool
	inserts, deletes int64
}

// readLeafCounters returns the CDC marks of the leaves of mtreeTable that
// have any, by leaf position.
func readLeafCounters(t *testing.T, ctx context.Context, tx pgx.Tx, mtreeTable string) map[int64]leafCounters {
	t.Helper()
	rows, err := tx.Query(ctx, fmt.Sprintf( // nosemgrep
		`SELECT node_position, dirty, inserts_since_tree_update, deletes_since_tree_update
		   FROM %s WHERE node_level = 0 AND (dirty OR inserts_since_tree_update <> 0 OR deletes_since_tree_update <> 0)`,
		mtreeTable))
	require.NoError(t, err)
	got := map[int64]leafCounters{}
	for rows.Next() {
		var pos int64
		var c leafCounters
		require.NoError(t, rows.Scan(&pos, &c.dirty, &c.inserts, &c.deletes))
		got[pos] = c
	}
	require.NoError(t, rows.Err())
	return got
}

// TestCDCLeafLookupEdgeKeys checks the leaf that CDC marks for keys below the
// first range_start, on a bound, inside a leaf and after the last
// range_start, with two leaves that have the same range_start. Of those two,
// the first is empty, so the key goes to the second. It also checks a first
// leaf that is empty or has no range_start. A tree without the leaf index
// must give the same leaves.
func TestCDCLeafLookupEdgeKeys(t *testing.T) {
	ctx := context.Background()
	want := map[int64]leafCounters{
		0: {dirty: true, inserts: 1, deletes: 1},
		2: {dirty: true, inserts: 1, deletes: 0},
		3: {dirty: true, inserts: 1, deletes: 1},
	}

	// Without the leaf index the lookup must mark the same leaves.
	for _, indexed := range []bool{true, false} {
		t.Run(fmt.Sprintf("simple, leaf index %v", indexed), func(t *testing.T) {
			tx := scratchTx(t, ctx, pgCluster.Node1Pool)
			mtreeTable := pgx.Identifier{leafLookupSchema, "ace_mtree_simple"}.Sanitize()
			require.NoError(t, queries.CreateSimpleMtreeTable(ctx, tx, mtreeTable, "integer"))
			if indexed {
				require.NoError(t, queries.CreateMtreeLeafIndex(ctx, tx, mtreeTable))
			}
			insertLeaves(t, ctx, tx, mtreeTable, []leafRow{
				{0, "100", "200"},
				{1, "200", "200"},
				{2, "200", "300"},
				{3, "300", "NULL"},
			})
			// Inserts: below the first leaf, on a bound, after the last.
			// Deletes: the first range_start, the last range_start.
			// Updates: inside leaf 0 and leaf 2.
			requireLeafOfEachKey(t, ctx, tx, mtreeTable, "", []string{"integer"}, want, []keyLeaf{
				{keyChange(queries.MtreeOpInsert, "5"), 0},
				{keyChange(queries.MtreeOpInsert, "200"), 2},
				{keyChange(queries.MtreeOpInsert, "10000"), 3},
				{keyChange(queries.MtreeOpDelete, "100"), 0},
				{keyChange(queries.MtreeOpDelete, "300"), 3},
				{keyChange(queries.MtreeOpUpdate, "199"), 0},
				{keyChange(queries.MtreeOpUpdate, "250"), 2},
			})
		})
	}

	// The empty leaf can also come after the leaf that owns its range_start.
	for _, indexed := range []bool{true, false} {
		t.Run(fmt.Sprintf("empty leaf last in a tie, leaf index %v", indexed), func(t *testing.T) {
			tx := scratchTx(t, ctx, pgCluster.Node1Pool)
			mtreeTable := pgx.Identifier{leafLookupSchema, "ace_mtree_tie"}.Sanitize()
			require.NoError(t, queries.CreateSimpleMtreeTable(ctx, tx, mtreeTable, "integer"))
			if indexed {
				require.NoError(t, queries.CreateMtreeLeafIndex(ctx, tx, mtreeTable))
			}
			insertLeaves(t, ctx, tx, mtreeTable, []leafRow{
				{0, "100", "200"},
				{1, "200", "300"},
				{2, "200", "200"},
				{3, "300", "NULL"},
			})
			requireLeafOfEachKey(t, ctx, tx, mtreeTable, "", []string{"integer"},
				map[int64]leafCounters{1: {dirty: true, inserts: 1}}, []keyLeaf{
					{keyChange(queries.MtreeOpInsert, "200"), 1},
					{keyChange(queries.MtreeOpUpdate, "250"), 1},
				})
		})
	}

	// The first leaf is empty and has the range_start of the second leaf, or
	// it has no range_start. A key below the next range_start belongs to the
	// first leaf, a key on it or above it to the next leaf.
	for _, c := range []struct {
		name   string
		leaves []leafRow
	}{
		{"empty first leaf", []leafRow{{0, "100", "100"}, {1, "100", "200"}, {2, "200", "NULL"}}},
		{"first leaf without start", []leafRow{{0, "NULL", "100"}, {1, "100", "200"}, {2, "200", "NULL"}}},
	} {
		for _, indexed := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, leaf index %v", c.name, indexed), func(t *testing.T) {
				tx := scratchTx(t, ctx, pgCluster.Node1Pool)
				mtreeTable := pgx.Identifier{leafLookupSchema, "ace_mtree_first"}.Sanitize()
				require.NoError(t, queries.CreateSimpleMtreeTable(ctx, tx, mtreeTable, "integer"))
				if indexed {
					require.NoError(t, queries.CreateMtreeLeafIndex(ctx, tx, mtreeTable))
				}
				insertLeaves(t, ctx, tx, mtreeTable, c.leaves)
				// Insert below the boundary, delete on it, update above it.
				requireLeafOfEachKey(t, ctx, tx, mtreeTable, "", []string{"integer"},
					map[int64]leafCounters{
						0: {dirty: true, inserts: 1},
						1: {dirty: true, deletes: 1},
					}, []keyLeaf{
						{keyChange(queries.MtreeOpInsert, "50"), 0},
						{keyChange(queries.MtreeOpDelete, "100"), 1},
						{keyChange(queries.MtreeOpUpdate, "150"), 1},
					})
			})
		}
	}

	for _, indexed := range []bool{true, false} {
		t.Run(fmt.Sprintf("composite, leaf index %v", indexed), func(t *testing.T) {
			tx := scratchTx(t, ctx, pgCluster.Node1Pool)
			keyType := pgx.Identifier{leafLookupSchema, "kt"}.Sanitize()
			_, err := tx.Exec(ctx, "CREATE TYPE "+keyType+" AS (a int, b text)") // nosemgrep
			require.NoError(t, err)
			mtreeTable := pgx.Identifier{leafLookupSchema, "ace_mtree_composite"}.Sanitize()
			require.NoError(t, queries.CreateCompositeMtreeTable(ctx, tx, mtreeTable, keyType))
			if indexed {
				require.NoError(t, queries.CreateMtreeLeafIndex(ctx, tx, mtreeTable))
			}
			k := func(a int, b string) string { return fmt.Sprintf("ROW(%d, '%s')::%s", a, b, keyType) }
			insertLeaves(t, ctx, tx, mtreeTable, []leafRow{
				{0, k(1, "b"), k(1, "m")},
				{1, k(1, "m"), k(1, "m")},
				{2, k(1, "m"), k(2, "a")},
				{3, k(2, "a"), "NULL"},
			})
			requireLeafOfEachKey(t, ctx, tx, mtreeTable, keyType, []string{"integer", "text"}, want, []keyLeaf{
				{keyChange(queries.MtreeOpInsert, "1", "a"), 0},
				{keyChange(queries.MtreeOpInsert, "1", "m"), 2},
				{keyChange(queries.MtreeOpInsert, "9", "z"), 3},
				{keyChange(queries.MtreeOpDelete, "1", "b"), 0},
				{keyChange(queries.MtreeOpDelete, "2", "a"), 3},
				{keyChange(queries.MtreeOpUpdate, "1", "c"), 0},
				{keyChange(queries.MtreeOpUpdate, "1", "z"), 2},
			})
		})
	}
}

// keyChange gives a change of the CDC counter update for the key whose key
// columns have the texts key.
func keyChange(op string, key ...string) queries.MtreeKeyChange {
	return queries.MtreeKeyChange{Op: op, Key: key}
}

// keyLeaf is a change and the position of the leaf that CDC must mark for
// it.
type keyLeaf struct {
	change queries.MtreeKeyChange
	leaf   int64
}

// requireLeafOfEachKey checks the leaves that CDC marks in mtreeTable. First
// it applies each change alone, in a savepoint that it rolls back, and
// checks that CDC marks only the leaf of that change, with the counter of
// its operation: in one call another change can mark the same leaf, and a
// wrong leaf for one key would not show. Then it applies all changes in one
// call and checks that the counters of each leaf add up to want.
func requireLeafOfEachKey(t *testing.T, ctx context.Context, tx pgx.Tx, mtreeTable, keyType string, castTypes []string,
	want map[int64]leafCounters, cases []keyLeaf) {
	t.Helper()
	changes := make([]queries.MtreeKeyChange, 0, len(cases))
	for _, c := range cases {
		changes = append(changes, c.change)
		one := leafCounters{dirty: true}
		switch c.change.Op {
		case queries.MtreeOpInsert:
			one.inserts = 1
		case queries.MtreeOpDelete:
			one.deletes = 1
		}
		sp, err := tx.Begin(ctx)
		require.NoError(t, err)
		require.NoError(t, queries.UpdateMtreeCounters(ctx, sp, mtreeTable, keyType, castTypes,
			[]queries.MtreeKeyChange{c.change}))
		require.Equal(t, map[int64]leafCounters{c.leaf: one}, readLeafCounters(t, ctx, sp, mtreeTable),
			"%s of key %v", c.change.Op, c.change.Key)
		require.NoError(t, sp.Rollback(ctx))
	}
	require.NoError(t, queries.UpdateMtreeCounters(ctx, tx, mtreeTable, keyType, castTypes, changes))
	require.Equal(t, want, readLeafCounters(t, ctx, tx, mtreeTable))
}

// leafTreeShape fills a tree table with n contiguous leaves and gives the CDC
// key texts of a key inside leaf i.
type leafTreeShape struct {
	name      string
	composite bool
	keyFields string // fields of a composite key type; "a int, b text" if empty
	pkeyType  string // the type of the key of a simple tree
	ddlType   string // the type of the tree columns, if not pkeyType
	// castTypes are the cast types of the key columns in the lookup.
	castTypes []string
	// fill is an INSERT ... SELECT: %[1]s is the tree table, %[2]s the key
	// type, $1 is n.
	fill string
	// key gives the texts of the key columns of a key inside leaf i.
	key func(i int) []string
}

var leafTreeShapes = []leafTreeShape{
	{
		name: "integer", pkeyType: "integer", castTypes: []string{"integer"},
		fill: `INSERT INTO %[1]s (node_level, node_position, range_start, range_end)
			SELECT 0, g, g * 10, CASE WHEN g = $1 - 1 THEN NULL ELSE (g + 1) * 10 END
			FROM generate_series(0, $1 - 1) g`,
		key: func(i int) []string { return []string{fmt.Sprint(i*10 + 5)} },
	},
	{
		name: "text", pkeyType: "text", castTypes: []string{"text"},
		fill: `INSERT INTO %[1]s (node_level, node_position, range_start, range_end)
			SELECT 0, g, lpad(g::text, 8, '0'), CASE WHEN g = $1 - 1 THEN NULL ELSE lpad((g + 1)::text, 8, '0') END
			FROM generate_series(0, $1 - 1) g`,
		key: func(i int) []string { return []string{fmt.Sprintf("%08dx", i)} },
	},
	// The collation of the tree columns is not the database default. The
	// comparison then takes the collation of the column, so the lookup can
	// still use the index.
	{
		name: "text_collate_c", pkeyType: "text", ddlType: `text COLLATE "C"`, castTypes: []string{"text"},
		fill: `INSERT INTO %[1]s (node_level, node_position, range_start, range_end)
			SELECT 0, g, lpad(g::text, 8, '0'), CASE WHEN g = $1 - 1 THEN NULL ELSE lpad((g + 1)::text, 8, '0') END
			FROM generate_series(0, $1 - 1) g`,
		key: func(i int) []string { return []string{fmt.Sprintf("%08dx", i)} },
	},
	{
		name: "composite", composite: true, castTypes: []string{"integer", "text"},
		fill: `INSERT INTO %[1]s (node_level, node_position, range_start, range_end)
			SELECT 0, g, ROW(g, 'k')::%[2]s, CASE WHEN g = $1 - 1 THEN NULL ELSE ROW(g + 1, 'k')::%[2]s END
			FROM generate_series(0, $1 - 1) g`,
		key: func(i int) []string { return []string{fmt.Sprint(i), "m"} },
	},
	// A field of the key type has a collation that is not the database
	// default, as mtree build gives it for such a key column.
	{
		name: "composite_collate_c", composite: true, castTypes: []string{"integer", "text"}, keyFields: `a int, b text COLLATE "C"`,
		fill: `INSERT INTO %[1]s (node_level, node_position, range_start, range_end)
			SELECT 0, g, ROW(g, 'k')::%[2]s, CASE WHEN g = $1 - 1 THEN NULL ELSE ROW(g + 1, 'k')::%[2]s END
			FROM generate_series(0, $1 - 1) g`,
		key: func(i int) []string { return []string{fmt.Sprint(i), "m"} },
	},
}

// makeLeafTree creates a tree table of the shape with n leaves and its leaf
// index, and returns the table, the key type for the lookup and the index name.
func makeLeafTree(t *testing.T, ctx context.Context, tx pgx.Tx, shape leafTreeShape, n int) (mtreeTable, keyType, indexName string) {
	t.Helper()
	relname := fmt.Sprintf("ace_mtree_%s_%d", shape.name, n)
	mtreeTable = pgx.Identifier{leafLookupSchema, relname}.Sanitize()
	keyType = shape.pkeyType
	if shape.composite {
		keyType = pgx.Identifier{leafLookupSchema, fmt.Sprintf("kt_%s_%d", shape.name, n)}.Sanitize()
		fields := shape.keyFields
		if fields == "" {
			fields = "a int, b text"
		}
		_, err := tx.Exec(ctx, "CREATE TYPE "+keyType+" AS ("+fields+")") // nosemgrep
		require.NoError(t, err)
		require.NoError(t, queries.CreateCompositeMtreeTable(ctx, tx, mtreeTable, keyType))
	} else {
		ddlType := shape.ddlType
		if ddlType == "" {
			ddlType = keyType
		}
		require.NoError(t, queries.CreateSimpleMtreeTable(ctx, tx, mtreeTable, ddlType))
	}
	_, err := tx.Exec(ctx, fmt.Sprintf(shape.fill, mtreeTable, keyType), n) // nosemgrep
	require.NoError(t, err)
	require.NoError(t, queries.CreateMtreeLeafIndex(ctx, tx, mtreeTable))
	_, err = tx.Exec(ctx, "ANALYZE "+mtreeTable) // nosemgrep
	require.NoError(t, err)
	err = tx.QueryRow(ctx, `SELECT c.relname FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
		WHERE i.indrelid = $1::regclass AND NOT i.indisprimary`, mtreeTable).Scan(&indexName)
	require.NoError(t, err)
	return mtreeTable, keyType, indexName
}

type planNode struct {
	NodeType     string     `json:"Node Type"`
	RelationName string     `json:"Relation Name"`
	IndexName    string     `json:"Index Name"`
	Parent       string     `json:"Parent Relationship"`
	SharedHit    int64      `json:"Shared Hit Blocks"`
	SharedRead   int64      `json:"Shared Read Blocks"`
	ActualLoops  float64    `json:"Actual Loops"`
	Plans        []planNode `json:"Plans"`
}

// walk calls f for p and for every plan node below it.
func (p planNode) walk(f func(planNode)) {
	f(p)
	for _, c := range p.Plans {
		c.walk(f)
	}
}

// explainSeq makes the name of each prepared statement unique: a statement
// stays in the session after its savepoint is rolled back.
var explainSeq int

// explainLookup runs the CDC counter update of keys, each key the texts of
// its key columns with the cast types castTypes, as a prepared statement
// with the given plan_cache_mode, under EXPLAIN ANALYZE, and undoes it. The
// statement has the parameters that CDC sends: one text[] of operations and
// one text[] for each key column. It returns the plan.
func explainLookup(t *testing.T, ctx context.Context, tx pgx.Tx, mtreeTable, keyType string, castTypes []string, mode string, keys [][]string) planNode {
	t.Helper()
	names := make([]string, len(castTypes))
	values := make([]string, len(castTypes))
	params := []string{"$1::text[]"}
	for i, typ := range castTypes {
		names[i] = fmt.Sprintf("k%d", i+1)
		values[i] = fmt.Sprintf("k.%s::%s", names[i], typ)
		params = append(params, fmt.Sprintf("$%d::text[]", i+2))
	}
	keyValue := values[0]
	if len(values) > 1 {
		keyValue = "ROW(" + strings.Join(values, ", ") + ")::" + keyType
	}
	sql, err := queries.RenderSQL(queries.SQLTemplates.UpdateMtreeCounters, map[string]any{
		"MtreeTable": mtreeTable,
		"KeyValue":   keyValue,
		"KeyColumns": strings.Join(names, ", "),
		"Arrays":     strings.Join(params, ", "),
	})
	require.NoError(t, err)

	sp, err := tx.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = sp.Rollback(ctx) }()
	_, err = sp.Exec(ctx, "SELECT set_config('plan_cache_mode', $1, true)", mode)
	require.NoError(t, err)
	explainSeq++
	name := fmt.Sprintf("leaf_lookup_%d", explainSeq)
	argTypes := strings.TrimSuffix(strings.Repeat("text[], ", len(params)), ", ")
	_, err = sp.Exec(ctx, "PREPARE "+name+"("+argTypes+") AS "+sql) // nosemgrep
	require.NoError(t, err)
	defer func() { _, _ = sp.Exec(ctx, "DEALLOCATE "+name) }() // nosemgrep

	// The arguments: the operations, then the texts of each key column.
	columns := make([][]string, len(castTypes)+1)
	for _, key := range keys {
		columns[0] = append(columns[0], queries.MtreeOpUpdate)
		for i, text := range key {
			columns[i+1] = append(columns[i+1], text)
		}
	}
	args := make([]string, len(columns))
	for i, texts := range columns {
		quoted := make([]string, len(texts))
		for j, text := range texts {
			quoted[j] = `"` + text + `"`
		}
		args[i] = "'{" + strings.ReplaceAll(strings.Join(quoted, ","), "'", "''") + "}'"
	}
	var out string
	err = sp.QueryRow(ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE "+name+"("+strings.Join(args, ", ")+")").Scan(&out) // nosemgrep
	require.NoError(t, err)
	var plans []struct {
		Plan planNode `json:"Plan"`
	}
	require.NoError(t, json.Unmarshal([]byte(out), &plans))
	require.Len(t, plans, 1)
	return plans[0].Plan
}

// requireLookupByIndex checks that the lookup of the leaf of a key, a subplan
// of the plan that reads the tree table, probes the index and never scans
// the leaves. The update of the found leaves may scan them when the planner
// finds that cheaper, as on a small tree; the buffer check of the caller
// catches a scan on a large one.
func requireLookupByIndex(t *testing.T, plan planNode, relname, index, label string) {
	t.Helper()
	lookups, usesIndex := 0, false
	plan.walk(func(p planNode) {
		if p.Parent != "SubPlan" {
			return
		}
		readsTree := false
		p.walk(func(q planNode) {
			readsTree = readsTree || q.RelationName == relname || q.IndexName == index
		})
		if !readsTree {
			return
		}
		lookups++
		require.Positive(t, p.ActualLoops, "%s: the lookup never runs", label)
		p.walk(func(q planNode) {
			if q.IndexName == index {
				usesIndex = true
			}
			require.False(t, q.NodeType == "Seq Scan" && q.RelationName == relname,
				"%s: the lookup scans the leaves", label)
		})
	})
	require.Equal(t, 1, lookups, "%s: want one lookup subplan", label)
	require.True(t, usesIndex, "%s: the lookup does not use %s", label, index)
}

// TestCDCLeafLookupUsesIndex checks that the CDC lookup finds the leaf of a
// key with the leaf index and never scans the leaves, with a custom and a
// generic plan, for one key and for many. It also checks that the cost of
// one key does not grow with the number of leaves: a tree of 20000 leaves
// reads about as many buffers as a tree of 2000 leaves. Buffers, not time,
// so the check does not depend on the speed of the machine.
func TestCDCLeafLookupUsesIndex(t *testing.T) {
	ctx := context.Background()
	const small, large = 2000, 20000

	for _, shape := range leafTreeShapes {
		t.Run(shape.name, func(t *testing.T) {
			tx := scratchTx(t, ctx, pgCluster.Node1Pool)
			type tree struct{ table, keyType, index, relname string }
			trees := map[int]tree{}
			for _, n := range []int{small, large} {
				table, keyType, index := makeLeafTree(t, ctx, tx, shape, n)
				trees[n] = tree{table, keyType, index, fmt.Sprintf("ace_mtree_%s_%d", shape.name, n)}
			}

			for _, mode := range []string{"force_custom_plan", "force_generic_plan"} {
				buffers := map[int]int64{}
				for _, n := range []int{small, large} {
					tr := trees[n]
					many := make([][]string, 0, 100)
					for i := 0; i < 100; i++ {
						many = append(many, shape.key(i*(n/100)))
					}
					for _, keys := range [][][]string{{shape.key(n / 2)}, many} {
						plan := explainLookup(t, ctx, tx, tr.table, tr.keyType, shape.castTypes, mode, keys)
						requireLookupByIndex(t, plan, tr.relname, tr.index,
							fmt.Sprintf("%s, %d leaves, %d keys", mode, n, len(keys)))
						if len(keys) == 1 {
							buffers[n] = plan.SharedHit + plan.SharedRead
						}
					}
				}
				require.LessOrEqual(t, buffers[large], buffers[small]+8,
					"%s: one key reads %d buffers with %d leaves and %d with %d leaves",
					mode, buffers[small], small, buffers[large], large)
			}
		})
	}
}

// leafIndexes returns the indexes of the tree table mtreeTable other than
// its primary key. A tree table that does not exist fails the test.
func leafIndexes(t *testing.T, ctx context.Context, db interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}, mtreeTable string) []string {
	t.Helper()
	rows, err := db.Query(ctx, `SELECT i.indexrelid::regclass::text FROM pg_index i
		WHERE i.indrelid = $1::regclass AND NOT i.indisprimary`, mtreeTable)
	require.NoError(t, err)
	indexes, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	return indexes
}

// TestCDCTreeWithoutLeafIndex checks that mtree build creates the leaf
// index, and that a CDC drain on a tree without it still marks the leaf of a
// changed row.
func TestCDCTreeWithoutLeafIndex(t *testing.T) {
	ctx := context.Background()
	pool := pgCluster.Node1Pool
	const name = "leaf_index_none"
	var task *mtree.MerkleTreeTask
	t.Cleanup(func() {
		if task != nil {
			teardownTreeAndCDC(t, task)
		}
		dropCDCTestTable(t, name)
	})

	setupCDCTestTable(t, ctx, name)
	newTask := newTestMerkleTreeTask(t, fmt.Sprintf("%s.%s", testSchema, name), []string{serviceN1})
	require.NoError(t, newTask.RunChecks(false))
	// The cleanup must tear down what init and build created, also when
	// they fail.
	task = newTask
	require.NoError(t, task.MtreeInit())
	require.NoError(t, task.BuildMtree())
	mtreeTable := pgx.Identifier{config.Get().MTree.Schema, fmt.Sprintf("ace_mtree_%s_%s", testSchema, name)}.Sanitize()
	indexes := leafIndexes(t, ctx, pool, mtreeTable)
	require.Len(t, indexes, 1, "mtree build must create the leaf index of %s", mtreeTable)
	_, err := noDDLReplicationPool(t).Exec(ctx, "DROP INDEX "+indexes[0]) // nosemgrep
	require.NoError(t, err)

	// The changed key is the start of the last leaf: a lookup that takes
	// the first leaf or the leaf before the owner marks the wrong leaf.
	var owner, key int64
	err = pool.QueryRow(ctx, "SELECT node_position, range_start FROM "+mtreeTable+ // nosemgrep
		" WHERE node_level = 0 ORDER BY node_position DESC LIMIT 1").Scan(&owner, &key)
	require.NoError(t, err)
	require.Positive(t, owner, "the tree %s must have more than one leaf", mtreeTable)
	changed := pgx.Identifier{testSchema, name}.Sanitize()
	tag, err := pool.Exec(ctx, "UPDATE "+changed+" SET email = 'leaf-index' WHERE index = $1", key) // nosemgrep
	require.NoError(t, err)
	require.Equal(t, int64(1), tag.RowsAffected())
	drainCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	require.NoError(t, cdc.UpdateFromCDC(drainCtx, pgCluster.ClusterNodes[0]))

	rows, err := pool.Query(ctx, "SELECT node_position FROM "+mtreeTable+ // nosemgrep
		" WHERE node_level = 0 AND dirty ORDER BY node_position")
	require.NoError(t, err)
	dirty, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	require.NoError(t, err)
	require.Equal(t, []int64{owner}, dirty, "the drain must mark the leaf that holds the changed row")
}

// TestMerkleTreeBuildWithBoundTooLargeForLeafIndex checks that a tree whose
// range_start is too large for an index entry still builds. Such a tree gets
// no leaf index.
func TestMerkleTreeBuildWithBoundTooLargeForLeafIndex(t *testing.T) {
	ctx := context.Background()
	env := newSpockEnv()
	qualified, safe := newUnreplicatedTable(t, env, "mtree_large_bound", "(id text PRIMARY KEY, payload text)")
	for _, pool := range env.pools() {
		_, err := pool.Exec(ctx, "INSERT INTO "+safe+" SELECT 'k' || g, 'row' FROM generate_series(1, 30) g") // nosemgrep
		require.NoError(t, err)
	}
	analyzeTable(t, env, safe)

	mtreeTask := env.newMerkleTreeTask(t, qualified, []string{env.ServiceN1, env.ServiceN2})
	require.NoError(t, mtreeTask.RunChecks(false))
	require.NoError(t, mtreeTask.MtreeInit())
	t.Cleanup(func() { teardownTreeAndCDC(t, mtreeTask) })

	// Random bytes in base64 do not compress, so the bound stays larger
	// than a btree entry can be.
	raw := make([]byte, 3000)
	_, err := rand.Read(raw)
	require.NoError(t, err)
	bound := "k5" + base64.StdEncoding.EncodeToString(raw)
	ranges, err := json.Marshal([]map[string]any{
		{"NodePosition": 0, "RangeStart": []string{"k1"}, "RangeEnd": []string{bound}},
		{"NodePosition": 1, "RangeStart": []string{bound}, "RangeEnd": nil},
	})
	require.NoError(t, err)
	rangesFile := filepath.Join(t.TempDir(), "ranges.json")
	require.NoError(t, os.WriteFile(rangesFile, ranges, 0o600))
	mtreeTask.RangesFile = rangesFile
	require.NoError(t, mtreeTask.BuildMtree())

	mtreeTable := pgx.Identifier{config.Get().MTree.Schema, "ace_mtree_" + strings.ReplaceAll(qualified, ".", "_")}.Sanitize()
	for _, pool := range env.pools() {
		require.Empty(t, leafIndexes(t, ctx, pool, mtreeTable), "%s must have no leaf index", mtreeTable)
	}
	tx, err := pgCluster.Node1Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	require.ErrorIs(t, queries.CreateMtreeLeafIndex(ctx, tx, mtreeTable), queries.ErrNoLeafIndex)
}

// teardownTreeAndCDC removes the tree of mtreeTask and then the CDC objects.
// The tree exists only after a successful build, so after a failure its
// teardown error is only logged.
func teardownTreeAndCDC(t *testing.T, mtreeTask *mtree.MerkleTreeTask) {
	t.Helper()
	report := t.Errorf
	if t.Failed() {
		report = t.Logf
	}
	if err := mtreeTask.MtreeTeardownTable(); err != nil {
		report("MtreeTeardownTable(%s) failed during cleanup: %v", mtreeTask.QualifiedTableName, err)
	}
	if err := mtreeTask.MtreeTeardown(); err != nil {
		report("MtreeTeardown failed during cleanup: %v", err)
	}
}

// TestMerkleTreeUpdateDropsLeafIndexForLargeBound checks that mtree update
// can split a leaf at a key that fits in the primary key index of the table
// but not in the leaf index, whose entries also hold the position. The tree
// keeps the new bound and loses the leaf index.
func TestMerkleTreeUpdateDropsLeafIndexForLargeBound(t *testing.T) {
	ctx := context.Background()
	env := newSpockEnv()
	qualified, safe := newUnreplicatedTable(t, env, "mtree_split_large_bound", "(id text PRIMARY KEY, payload text)")

	// Random bytes in base64 do not compress.
	raw := make([]byte, 3000)
	_, err := rand.Read(raw)
	require.NoError(t, err)
	long := "z" + base64.StdEncoding.EncodeToString(raw)
	keyLen := longestIndexKey(t, ctx, long)

	for _, pool := range env.pools() {
		_, err := pool.Exec(ctx, "INSERT INTO "+safe+" SELECT 'k' || g, 'row' FROM generate_series(1, 30) g") // nosemgrep
		require.NoError(t, err)
	}
	analyzeTable(t, env, safe)

	mtreeTask := env.newMerkleTreeTask(t, qualified, []string{env.ServiceN1, env.ServiceN2})
	mtreeTask.BlockSize = 100
	mtreeTask.OverrideBlockSize = true
	require.NoError(t, mtreeTask.RunChecks(false))
	require.NoError(t, mtreeTask.MtreeInit())
	t.Cleanup(func() { teardownTreeAndCDC(t, mtreeTask) })
	require.NoError(t, mtreeTask.BuildMtree())

	mtreeTable := pgx.Identifier{config.Get().MTree.Schema, "ace_mtree_" + strings.ReplaceAll(qualified, ".", "_")}.Sanitize()
	for _, pool := range env.pools() {
		require.Len(t, leafIndexes(t, ctx, pool, mtreeTable), 1, "mtree build must create the leaf index of %s", mtreeTable)
	}

	// Keys of the longest length after the last key: the last leaf grows,
	// and mtree update splits it at some of them.
	for _, pool := range env.pools() {
		for i := 0; i < 300; i++ {
			key := fmt.Sprintf("z%03d", i) + long[4:keyLen]
			_, err := pool.Exec(ctx, "INSERT INTO "+safe+" VALUES ($1, 'row')", key) // nosemgrep
			require.NoError(t, err)
		}
	}
	require.NoError(t, mtreeTask.UpdateMtree(false))

	for _, pool := range env.pools() {
		require.Empty(t, leafIndexes(t, ctx, pool, mtreeTable), "%s must lose its leaf index", mtreeTable)
		var leaves, longStarts int64
		err := pool.QueryRow(ctx, "SELECT count(*), count(*) FILTER (WHERE length(range_start) = $1) FROM "+mtreeTable+ // nosemgrep
			" WHERE node_level = 0", keyLen).Scan(&leaves, &longStarts)
		require.NoError(t, err)
		require.Greater(t, leaves, int64(2), "mtree update must split the last leaf of %s", mtreeTable)
		require.Positive(t, longStarts, "a leaf of %s must start at a long key", mtreeTable)
	}
}

// longestIndexKey returns the length of the longest prefix of s that fits in
// an entry of a text primary key index.
func longestIndexKey(t *testing.T, ctx context.Context, s string) int {
	t.Helper()
	tx, err := pgCluster.Node1Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx, "CREATE TEMP TABLE longest_index_key (id text PRIMARY KEY)")
	require.NoError(t, err)
	for n := 2720; n > 2600; n-- {
		sp, err := tx.Begin(ctx)
		require.NoError(t, err)
		_, err = sp.Exec(ctx, "INSERT INTO longest_index_key VALUES ($1)", s[:n])
		require.NoError(t, sp.Rollback(ctx))
		if err == nil {
			return n
		}
		require.True(t, queries.IsIndexEntryTooLarge(err), "probe insert: %v", err)
	}
	t.Fatalf("no key of 2601 to 2720 bytes fits in a primary key index entry")
	return 0
}
