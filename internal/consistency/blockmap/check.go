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
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/pgedge/ace/pkg/logger"
)

// ErrStructure means that the block list of a table is broken on a node,
// or that the block lists of the nodes do not have the same blocks. It is
// not a difference in the data of the table.
var ErrStructure = errors.New("structural error of the block map")

// blockStart is the start of a block as text, one value per key column. A
// nil value is NULL.
type blockStart []*string

// open reports whether all columns of the start are NULL.
func (s blockStart) open() bool {
	for _, v := range s {
		if v != nil {
			return false
		}
	}
	return true
}

// someNull reports whether a column of the start is NULL.
func (s blockStart) someNull() bool {
	for _, v := range s {
		if v == nil {
			return true
		}
	}
	return false
}

// equal reports whether two starts have the same text in each column. Two
// values are the same for ACE when their text is the same.
func (s blockStart) equal(o blockStart) bool {
	if len(s) != len(o) {
		return false
	}
	for i := range s {
		if (s[i] == nil) != (o[i] == nil) || (s[i] != nil && *s[i] != *o[i]) {
			return false
		}
	}
	return true
}

// String returns the start for messages.
func (s blockStart) String() string {
	if s.open() {
		return "the open start"
	}
	parts := make([]string, len(s))
	for i, v := range s {
		if v == nil {
			parts[i] = "NULL"
		} else {
			parts[i] = *v
		}
	}
	return "(" + strings.Join(parts, ", ") + ")"
}

// nodeBlocks is the block list of a table on one node, in key order: the
// start, the hash and the dirty flag of each block. gen is the generation
// of the list, read in the same statement as the blocks; it is the zero
// time when the list has no blocks or the table has no row in the
// metadata.
type nodeBlocks struct {
	node   string
	gen    time.Time
	starts []blockStart
	hashes [][]byte
	dirty  []bool
}

// checkStructure runs the structural check of the block lists of table q.
// On each node, exactly one block, the first one, has the open start, and
// no other block has a NULL in a start column. Between the nodes, the block
// lists have the same starts. The first problem that it finds is returned
// as an error that wraps ErrStructure.
func checkStructure(q string, lists []nodeBlocks) error {
	for _, l := range lists {
		if err := checkNodeStructure(q, l); err != nil {
			return err
		}
	}
	for _, l := range lists[1:] {
		if err := sameStarts(q, lists[0], l); err != nil {
			return err
		}
	}
	return nil
}

// checkNodeStructure runs the part of the structural check of table q on
// one node.
func checkNodeStructure(q string, l nodeBlocks) error {
	if len(l.starts) == 0 || !l.starts[0].open() {
		return structureError(q, "node %s has no block with the open start", l.node)
	}
	for _, s := range l.starts[1:] {
		switch {
		case s.open():
			return structureError(q, "node %s has more than one block with the open start", l.node)
		case s.someNull():
			return structureError(q, "node %s has a block with only some NULL columns in its start %s", l.node, s)
		}
	}
	return nil
}

// sameStarts runs the part of the structural check of table q between the
// nodes of the lists a and b.
func sameStarts(q string, a, b nodeBlocks) error {
	for i := 0; i < len(a.starts) || i < len(b.starts); i++ {
		switch {
		case i >= len(b.starts):
			return structureError(q, "node %s has a block that starts at %s, and node %s has none", a.node, a.starts[i], b.node)
		case i >= len(a.starts):
			return structureError(q, "node %s has a block that starts at %s, and node %s has none", b.node, b.starts[i], a.node)
		case !a.starts[i].equal(b.starts[i]):
			return structureError(q, "after the same %d blocks, the next block starts at %s on node %s and at %s on node %s",
				i, a.starts[i], a.node, b.starts[i], b.node)
		}
	}
	return nil
}

// structureError returns an error of the block lists of table q that wraps
// ErrStructure, with the problem in format and args.
func structureError(q, format string, args ...any) error {
	return fmt.Errorf("%w of %s: %s. HINT: run blockmap build %s again",
		ErrStructure, q, fmt.Sprintf(format, args...), q)
}

// Check runs the structural check of the block lists of the table
// QualifiedTableName on the nodes of the task, or of every table with a
// block list on a node when QualifiedTableName is empty. Before the
// structural check of a table, it checks that every node has a block list
// of the table from one build that this release can use. It reads only the
// block lists of the tables that it checks, so a block list of another
// table that cannot be used does not stop the check of one table. It
// returns the problems of all tables that it found.
func (t *Task) Check() error {
	t.command = "check"
	t.poolSize = 1
	single := t.QualifiedTableName != ""
	nodes, err := t.claimedNodes(func(states []*nodeState) error {
		if !single {
			if err := onAllNodes(states); err != nil {
				return err
			}
			return t.checkConflicts(states, "")
		}
		schema, table, err := splitTableName(t.QualifiedTableName)
		if err != nil {
			return err
		}
		if err := t.checkConflicts(states, t.QualifiedTableName); err != nil {
			return err
		}
		return t.listGeneration(states, schema, table)
	})
	if err != nil {
		return err
	}
	defer closePools(nodes)
	names := []string{t.QualifiedTableName}
	if !single {
		if names, err = t.tablesOf(nodes); err != nil {
			return err
		}
	}
	var errs []error
	for _, q := range names {
		if err := t.checkTable(nodes, q); err != nil {
			errs = append(errs, err)
			continue
		}
		logger.Info("The block lists of %s have no structural error", q)
	}
	if len(errs) > 0 {
		return fmt.Errorf("%d of %d tables failed the check: %w", len(errs), len(names), errors.Join(errs...))
	}
	return nil
}

// checkTable checks that every node has a block list of table q from one
// build that this release can use, and runs the structural check of the
// block lists. A build or a split of blocks can change a block list while
// the lists are read; each gives the list a new generation. So it reads the
// generations again after the lists and returns an error if they changed:
// the lists that it read can come from different versions.
func (t *Task) checkTable(nodes []*node, q string) error {
	schema, table, err := splitTableName(q)
	if err != nil {
		return err
	}
	before, err := t.tableGenerations(nodes, schema, table)
	if err != nil {
		return err
	}
	if err := oneGeneration(before, q); err != nil {
		return err
	}
	blocks, err := t.loadTableLists(nodes, q)
	if err != nil {
		return err
	}
	after, err := t.tableGenerations(nodes, schema, table)
	if err != nil {
		return err
	}
	if err := generationKept(before, after, q); err != nil {
		return err
	}
	return checkStructure(q, blocks)
}

// generationKept returns nil if the block lists of table q still have,
// after the read, the generation that they had before it. The lists before
// must have one generation. If the lists after have different generations,
// it returns ErrNotOnAllNodes, whose text names the nodes behind a split
// that did not finish. If they have one new generation, it returns
// ErrListsChanged.
func generationKept(before, after []nodeList, q string) error {
	if err := oneGeneration(after, q); err != nil {
		return err
	}
	if !after[0].gen.Equal(before[0].gen) {
		return fmt.Errorf("%w: the block lists of %s changed during the check; run blockmap check again",
			ErrListsChanged, q)
	}
	return nil
}

// tableGenerations reads the generation of the block list of table
// schema.table on each node.
func (t *Task) tableGenerations(nodes []*node, schema, table string) ([]nodeList, error) {
	lists := make([]nodeList, len(nodes))
	for i, n := range nodes {
		var err error
		if lists[i], err = readGeneration(t.Ctx, n.pool, n.name, schema, table); err != nil {
			return nil, err
		}
	}
	return lists, nil
}

// tablesOf returns the tables with a block list on a node of nodes, in name
// order.
func (t *Task) tablesOf(nodes []*node) ([]string, error) {
	seen := map[string]bool{}
	var names []string
	for _, n := range nodes {
		tables, err := builtTables(t.Ctx, n.pool)
		if err != nil {
			return nil, fmt.Errorf("node %s: failed to read the tables with a block list: %w", n.name, err)
		}
		for _, q := range tables {
			if !seen[q] {
				seen[q] = true
				names = append(names, q)
			}
		}
	}
	sort.Strings(names)
	return names, nil
}
