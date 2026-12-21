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
	"reflect"
	"strings"
	"testing"
	"time"
)

// startSplit starts a split of the first block of s.t into three blocks on
// nodes. The split sends its error to the returned channel.
func startSplit(t *testing.T, nodes []*node) chan error {
	t.Helper()
	gen := testGeneration(t, nodes[0]).gen
	done := make(chan error, 1)
	go func() {
		c := splitCandidate{node: nodes[0].name, q: "s.t"}
		done <- (&Task{}).applySplit(context.Background(), nodes, c, gen, [][]string{{"3"}, {"6"}})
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
	nodes := structureTestNodes(t, &ended, "a")
	n := nodes[0]
	if err := waitSplit(t, &ended, startSplit(t, nodes)); err != nil {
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

// TestSplitFromOldCut checks that a split does not apply a cut that was made
// before another split changed the block lists: a block of the other split
// would keep the hash of its old range.
func TestSplitFromOldCut(t *testing.T) {
	ended := true
	nodes := structureTestNodes(t, &ended, "a", "b")
	ctx := context.Background()
	c := splitCandidate{node: nodes[0].name, q: "s.t"}
	gen := testGeneration(t, nodes[0]).gen
	if err := (&Task{}).applySplit(ctx, nodes, c, gen, [][]string{{"4"}, {"8"}}); err != nil {
		t.Fatal(err)
	}
	if err := (&Task{}).applySplit(ctx, nodes, c, gen, [][]string{{"3"}, {"6"}}); !errors.Is(err, errNotOneGeneration) {
		t.Fatalf("a split from an old cut gave %v, want errNotOneGeneration", err)
	}
	for _, n := range nodes {
		if got := testStarts(t, n); !reflect.DeepEqual(got, [][]string{nil, {"4"}, {"8"}, {"10"}}) {
			t.Fatalf("starts on %s = %v, want those of the first split", n.name, got)
		}
	}
}

// TestSplitFailedCommit checks that a split whose commit fails on a node
// ends, names the nodes that confirmed the commit and says that the result
// on the other nodes is not known. Each pool has one connection, so the
// split must end the open transactions of the later nodes.
func TestSplitFailedCommit(t *testing.T) {
	ended := false
	nodes := structureTestNodes(t, &ended, "a", "b", "c")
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
	err := waitSplit(t, &ended, startSplit(t, nodes))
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
