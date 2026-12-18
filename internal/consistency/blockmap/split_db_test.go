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
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/pkg/config"
)

// splitTestApp is the application_name of the sessions of the split tests.
const splitTestApp = "ace_blockmap_split_test"

// splitTestNodes returns one node per table of tables, all in the database
// of ACE_TEST_DSN, each with a pool of one connection and a block list of
// two blocks of one generation. The node of the i-th table is named n<i+1>,
// and all nodes keep their block list under the name s.t. The test needs a
// PostgreSQL server: it skips without ACE_TEST_DSN. ended tells the cleanup
// whether the pools are free: a pool that a test left blocked is not closed.
func splitTestNodes(t *testing.T, ended *bool, tables ...string) []*node {
	t.Helper()
	dsn := os.Getenv("ACE_TEST_DSN")
	if dsn == "" {
		t.Skip("ACE_TEST_DSN is not set")
	}
	prev := config.Get()
	config.Set(&config.Config{BlockMap: config.BlockMapConfig{Schema: "ace_blockmap_split_test"}})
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
			WHERE application_name = $1`, splitTestApp)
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
		cfg.ConnConfig.RuntimeParams["application_name"] = splitTestApp
		pool, err := pgxpool.NewWithConfig(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if *ended {
				pool.Close()
			}
		})
		info := &tableInfo{schema: "s", table: tbl, key: []string{"id"}, keyCols: cols, blockSize: 1}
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

// startSplit starts a split of the first block of s.t into three blocks on
// nodes. The split sends its error to the returned channel.
func startSplit(nodes []*node) chan error {
	done := make(chan error, 1)
	go func() {
		c := splitCandidate{node: nodes[0].name, q: "s.t"}
		done <- (&Task{}).applySplit(context.Background(), nodes, c, [][]string{{"3"}, {"6"}})
	}()
	return done
}

// waitSplit returns the error of the split of done, or fails the test if
// the split does not end in time.
func waitSplit(t *testing.T, ended *bool, done chan error) error {
	t.Helper()
	select {
	case err := <-done:
		*ended = true
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("the split did not end")
		return nil
	}
}

// TestSplitKeepsBlockLists checks that a split does not change the text
// that a stream compares when it gets the slot again, so that a stream does
// not stop on a split of its own command, and that a new block table, as a
// build makes it, changes that text.
func TestSplitKeepsBlockLists(t *testing.T) {
	ended := false
	nodes := splitTestNodes(t, &ended, "a")
	n := nodes[0]
	if err := waitSplit(t, &ended, startSplit(nodes)); err != nil {
		t.Fatalf("split: %v", err)
	}
	if err := checkLists(context.Background(), n); err != nil {
		t.Fatalf("a split made the stream stop: %v", err)
	}
	cols := []keyColumn{{name: "id", typ: "integer"}}
	for _, sql := range createObjectsSQL("s", "a", cols) {
		if _, err := n.pool.Exec(context.Background(), sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	if err := checkLists(context.Background(), n); !errors.Is(err, ErrListsChanged) {
		t.Fatalf("a new block table gave %v, want ErrListsChanged", err)
	}
}

// TestSplitFailedCommit checks that a split whose commit fails on a node
// ends, names the nodes that confirmed the commit and says that the result
// on the other nodes is not known. Each pool has one connection, so the
// split must end the open transactions of the later nodes.
func TestSplitFailedCommit(t *testing.T) {
	ended := false
	nodes := splitTestNodes(t, &ended, "a", "b", "c")
	bt := blockTableName("s", "b")
	fn := schemaIdent() + ".refuse_commit"
	for _, sql := range []string{
		`CREATE FUNCTION ` + fn + `() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RAISE EXCEPTION ''commit refused''; END'`,
		`CREATE CONSTRAINT TRIGGER refuse_commit AFTER INSERT ON ` + bt + `
			DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION ` + fn + `()`,
	} {
		if _, err := nodes[0].pool.Exec(context.Background(), sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	err := waitSplit(t, &ended, startSplit(nodes))
	if err == nil || !strings.Contains(err.Error(), "node(s) n1 confirmed the commit") ||
		!strings.Contains(err.Error(), "the result on the other nodes is not known") {
		t.Fatalf("split: got error %v, want a failed commit on node n2 after node n1", err)
	}
	for _, n := range nodes {
		if _, err := blockLists(context.Background(), n.pool); err != nil {
			t.Fatalf("node %s: the pool is not free after the split: %v", n.name, err)
		}
	}
}

// TestSplitStepError checks that a lock that is not free in the lock
// timeout of a split is a busy lock in every step, so that the split tries
// again, and that other errors are not.
func TestSplitStepError(t *testing.T) {
	n := &node{nodeState: &nodeState{name: "n1"}}
	busy := splitStepError(n, "add the new blocks", &pgconn.PgError{Code: "55P03"})
	if !errors.Is(busy, errLockBusy) || !strings.Contains(busy.Error(), "node n1: failed to add the new blocks") {
		t.Fatalf("a lock timeout gave %v", busy)
	}
	if err := splitStepError(n, "store the generation", errors.New("other")); errors.Is(err, errLockBusy) {
		t.Fatalf("another error gave %v", err)
	}
}
