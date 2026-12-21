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
	"os"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/pkg/config"
)

// structureTestApp is the application_name of the sessions of the tests of the structure.
const structureTestApp = "ace_blockmap_structure_test"

// structureTestNodes returns one node per table of tables, all in the database
// of ACE_TEST_DSN, each with a pool of one connection and a block list of
// two blocks of one generation. The node of the i-th table is named n<i+1>,
// and all nodes keep their block list under the name s.t. The test needs a
// PostgreSQL server: it skips without ACE_TEST_DSN. ended tells the cleanup
// whether the pools are free: a pool that a test left blocked is not closed.
func structureTestNodes(t *testing.T, ended *bool, tables ...string) []*node {
	t.Helper()
	dsn := os.Getenv("ACE_TEST_DSN")
	if dsn == "" {
		t.Skip("ACE_TEST_DSN is not set")
	}
	prev := config.Get()
	config.Set(&config.Config{BlockMap: config.BlockMapConfig{Schema: "ace_blockmap_structure_test"}})
	t.Cleanup(func() { config.Set(prev) })
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	drop := "DROP SCHEMA IF EXISTS " + schemaIdent() + " CASCADE"
	t.Cleanup(func() {
		// Sessions of a pool that a failed test left blocked still hold
		// locks in the schema.
		_, _ = admin.Exec(context.Background(), `SELECT pg_terminate_backend(pid) FROM pg_stat_activity
			WHERE application_name = $1`, structureTestApp)
		if _, err := admin.Exec(context.Background(), drop); err != nil {
			t.Errorf("%s: %v", drop, err)
		}
		admin.Close()
	})
	stmts := append([]string{drop}, initSchemaSQL()...)
	cols := []keyColumn{{name: "id", typ: "integer"}}
	gen := newGeneration(time.Time{})
	var nodes []*node
	for i, tbl := range tables {
		stmts = append(stmts, createObjectsSQL("s", tbl, cols)...)
		stmts = append(stmts, indexSQL("s", tbl, 1)...)
		stmts = append(stmts, "INSERT INTO "+blockTableName("s", tbl)+" (s_1) VALUES (NULL), (10)")
		cfg, err := pgxpool.ParseConfig(dsn)
		if err != nil {
			t.Fatal(err)
		}
		cfg.MaxConns = 1
		cfg.ConnConfig.RuntimeParams["application_name"] = structureTestApp
		pool, err := pgxpool.NewWithConfig(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if *ended {
				pool.Close()
			}
		})
		info := &tableInfo{schema: "s", table: tbl, key: []string{"id"}, keyCols: cols}
		nodes = append(nodes, &node{
			nodeState: &nodeState{name: "n" + string(rune('1'+i)), pool: pool},
			tables:    map[string]*tableInfo{"s.t": info},
		})
	}
	for _, sql := range stmts {
		if _, err := admin.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	for _, tbl := range tables {
		if _, err := admin.Exec(ctx, `INSERT INTO `+metadataTableName()+` (schema_name, table_name, generation,
			key, block_size, block_table, hash_version, hash_basis, shape)
			VALUES ('s', $1, $2, '{id}', 1, $3, 1, 'text', '{}')`, tbl, gen, blockTableBase("s", tbl)); err != nil {
			t.Fatal(err)
		}
	}
	if err := readLists(ctx, nodes); err != nil {
		t.Fatal(err)
	}
	return nodes
}

// testStarts returns the starts of the block list of s.t on node n.
func testStarts(t *testing.T, n *node) [][]string {
	t.Helper()
	starts, err := readStarts(context.Background(), n.pool, n.tables["s.t"])
	if err != nil {
		t.Fatalf("node %s: %v", n.name, err)
	}
	return starts
}

// testGeneration returns the generations of the block list of s.t on node
// n.
func testGeneration(t *testing.T, n *node) nodeList {
	t.Helper()
	info := n.tables["s.t"]
	l, err := readGeneration(context.Background(), n.pool, n.name, info.schema, info.table)
	if err != nil {
		t.Fatalf("node %s: %v", n.name, err)
	}
	return l
}

// testDirty returns the starts of the dirty blocks without a hash of s.t on
// node n, in key order.
func testDirty(t *testing.T, n *node) [][]string {
	t.Helper()
	info := n.tables["s.t"]
	rows, err := n.pool.Query(context.Background(), `SELECT s_1 FROM `+blockTableName(info.schema, info.table)+`
		WHERE dirty AND hash IS NULL ORDER BY s_1 NULLS FIRST`)
	if err != nil {
		t.Fatal(err)
	}
	var out [][]string
	for rows.Next() {
		var v *int
		if err := rows.Scan(&v); err != nil {
			t.Fatal(err)
		}
		if v == nil {
			out = append(out, nil)
		} else {
			out = append(out, []string{strconv.Itoa(*v)})
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// testHashAll gives every block of s.t on node n a hash and no dirty mark.
func testHashAll(t *testing.T, n *node) {
	t.Helper()
	info := n.tables["s.t"]
	if _, err := n.pool.Exec(context.Background(), `UPDATE `+blockTableName(info.schema, info.table)+
		` SET dirty = false, hash = '\x01'`); err != nil {
		t.Fatal(err)
	}
}

// TestStructureExpectsGeneration checks that a change of the structure does
// not commit on a block list of another generation, and that a start to
// clear that is not in the block list stops the change.
func TestStructureExpectsGeneration(t *testing.T) {
	ended := true
	nodes := structureTestNodes(t, &ended, "a")
	n := nodes[0]
	ctx := context.Background()
	gen := testGeneration(t, n).gen
	err := pgx.BeginFunc(ctx, n.pool, func(tx pgx.Tx) error {
		return applyStructure(ctx, tx, n, n.tables["s.t"], structureChange{
			expect: newGeneration(gen), add: [][]string{{"3"}}, gen: gen,
		})
	})
	if !errors.Is(err, errNotOneGeneration) {
		t.Fatalf("another generation gave %v", err)
	}
	err = pgx.BeginFunc(ctx, n.pool, func(tx pgx.Tx) error {
		return applyStructure(ctx, tx, n, n.tables["s.t"], structureChange{
			expect: gen, add: [][]string{{"3"}}, clear: [][]string{{"5"}}, gen: newGeneration(gen),
		})
	})
	if err == nil {
		t.Fatal("a start to clear that is not in the block list was accepted")
	}
	if got := testStarts(t, n); !reflect.DeepEqual(got, [][]string{nil, {"10"}}) {
		t.Fatalf("starts = %v, want them unchanged", got)
	}
}
