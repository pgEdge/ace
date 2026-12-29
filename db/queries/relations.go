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

package queries

import (
	"context"
	"fmt"
	"strings"
)

// RelationInfo is one relation in an inheritance tree.
type RelationInfo struct {
	Schema  string
	Name    string
	RelKind string // r = heap, p = partitioned, f = foreign
	Depth   int    // 0 for the table the tree was built from
	Parent  string // qualified parent name, "" for the root
}

// Qualified returns schema.name without quoting.
func (r RelationInfo) Qualified() string {
	return r.Schema + "." + r.Name
}

// RelationTree is a table together with every relation that inherits from it,
// directly or through intermediate parents.
type RelationTree struct {
	Root        RelationInfo
	Descendants []RelationInfo // ordered by depth, then name
}

// ForeignRelations lists the qualified names of every foreign relation in
// the tree, root first, then in tree order.
func (t *RelationTree) ForeignRelations() []string {
	var out []string
	if t.Root.RelKind == "f" {
		out = append(out, t.Root.Qualified())
	}
	for _, d := range t.Descendants {
		if d.RelKind == "f" {
			out = append(out, d.Qualified())
		}
	}
	return out
}

// HeapLeaves lists the relations that actually store rows: the root if it is
// a heap table, then every heap descendant. Partitioned relations hold no
// rows and are skipped; foreign relations are skipped. It is the one rule
// that turns the name of a table into the tables that ACE reads.
func (t *RelationTree) HeapLeaves() []RelationInfo {
	var out []RelationInfo
	if t.Root.RelKind == "r" {
		out = append(out, t.Root)
	}
	for _, d := range t.Descendants {
		if d.RelKind == "r" {
			out = append(out, d)
		}
	}
	return out
}

// IsInherited reports whether anything inherits from the root.
func (t *RelationTree) IsInherited() bool {
	return len(t.Descendants) > 0
}

// GetRelationTree returns the tree of schema.table. It returns nil, nil when
// the table does not exist.
func GetRelationTree(ctx context.Context, db DBQuerier, schema, table string) (*RelationTree, error) {
	trees, err := GetRelationTrees(ctx, db, []QualifiedName{{Schema: schema, Name: table}})
	if err != nil {
		return nil, err
	}
	return trees[0], nil
}

// GetRelationTrees returns the tree of each of tables, in the same order, or
// nil for a table that does not exist. A relation reachable through more than
// one parent (multiple inheritance) is in a tree once.
func GetRelationTrees(ctx context.Context, db DBQuerier, tables []QualifiedName) ([]*RelationTree, error) {
	trees := make([]*RelationTree, len(tables))
	if len(tables) == 0 {
		return trees, nil
	}
	sql, err := RenderSQL(SQLTemplates.GetRelationTrees, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to render GetRelationTrees SQL: %w", err)
	}
	schemas, names := make([]string, len(tables)), make([]string, len(tables))
	for i, t := range tables {
		schemas[i], names[i] = t.Schema, t.Name
	}
	// The query text is a fixed template; the names travel as bind
	// parameters, so nothing from the caller is spliced into the SQL.
	rows, err := db.Query(ctx, sql, schemas, names) // nosemgrep
	if err != nil {
		return nil, fmt.Errorf("query to get the relation trees of %d table(s) failed: %w", len(tables), err)
	}
	defer rows.Close()

	relations := make([][]RelationInfo, len(tables))
	for rows.Next() {
		var ord int64
		var r RelationInfo
		if err := rows.Scan(&ord, &r.Schema, &r.Name, &r.RelKind, &r.Depth, &r.Parent); err != nil {
			return nil, fmt.Errorf("failed to scan relation tree row: %w", err)
		}
		relations[ord-1] = append(relations[ord-1], r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating relation tree rows: %w", err)
	}
	for i := range tables {
		if trees[i], err = buildRelationTree(relations[i]); err != nil {
			return nil, fmt.Errorf("relation tree for %s: %w", tables[i], err)
		}
	}
	return trees, nil
}

// buildRelationTree folds the query's rows, ordered by depth with the root
// first, into a tree. A relation that appears more than once (reachable
// through several parents) is kept once. It returns nil, nil for no rows.
func buildRelationTree(relations []RelationInfo) (*RelationTree, error) {
	var tree *RelationTree
	seen := make(map[QualifiedName]bool)
	for _, r := range relations {
		key := QualifiedName{Schema: r.Schema, Name: r.Name}
		if r.Depth == 0 {
			tree = &RelationTree{Root: r}
			seen[key] = true
			continue
		}
		if tree == nil {
			return nil, fmt.Errorf("has a descendant before its root")
		}
		if seen[key] {
			continue
		}
		seen[key] = true
		tree.Descendants = append(tree.Descendants, r)
	}
	return tree, nil
}

// UnsupportedReason says why ACE cannot work with the tree's root relation,
// or returns "" for a heap or partitioned table. Every other kind gets a
// message naming what it is. The text reads as a predicate on the table
// name, e.g. "'s.t' is a foreign table; ...".
func (t *RelationTree) UnsupportedReason() string {
	switch t.Root.RelKind {
	case "r", "p":
		return ""
	case "f":
		return "is a foreign table; its rows live outside PostgreSQL and it cannot have a primary key, so ACE has nothing to compare"
	case "v", "m":
		return "is a view; ACE compares tables"
	case "S":
		return "is a sequence; ACE compares tables"
	case "c":
		return "is a composite type; ACE compares tables"
	case "i", "I":
		return "is an index; ACE compares tables"
	case "t":
		return "is a TOAST table; ACE compares tables"
	default:
		return fmt.Sprintf("is not a table (relkind %q); ACE compares tables", t.Root.RelKind)
	}
}

// maxNamed is the largest number of relations that a message names. A table
// can have thousands of partitions.
const maxNamed = 10

// NoRowsReason says why the root relation has no rows of its own that ACE can
// compare or repair, or returns "" for a heap table. A query with ONLY on a
// partitioned table gives no rows and no error, so a command that reads the
// rows of one table must refuse it.
func (t *RelationTree) NoRowsReason() string {
	if t.Root.RelKind != "p" {
		return t.UnsupportedReason()
	}
	leaves := t.HeapLeaves()
	if len(leaves) == 0 {
		return "is a partitioned table with no partitions that store rows"
	}
	names := make([]string, 0, maxNamed+1)
	for i, l := range leaves {
		if i == maxNamed {
			names = append(names, fmt.Sprintf("and %d more", len(leaves)-maxNamed))
			break
		}
		names = append(names, l.Qualified())
	}
	return fmt.Sprintf("is a partitioned table and stores no rows; its rows are in its partitions (%s)", strings.Join(names, ", "))
}

// HotTableHint looks for a table named "_<table>" next to a view. Some
// tiering extensions, coldfront among them, rename the real table that way
// and put a view in its place, so the underscore table may be the data the
// user meant to compare. When found, and ACE could compare it, it returns a
// sentence mentioning that table; otherwise "".
func HotTableHint(ctx context.Context, db DBQuerier, schema, table string) (string, error) {
	hot, err := GetRelationTree(ctx, db, schema, "_"+table)
	if err != nil {
		return "", err
	}
	return hotTableHintText(schema, table, hot), nil
}

// hotTableHintText renders the hint for a candidate hot table, or "" when
// there is none or ACE would refuse it anyway.
func hotTableHintText(schema, table string, hot *RelationTree) string {
	if hot == nil || hot.UnsupportedReason() != "" {
		return ""
	}
	return fmt.Sprintf(" A table named '%s' also exists. It may be the table behind this view (tiering extensions such as coldfront use this layout); if so, compare '%s' instead.",
		hot.Root.Qualified(), hot.Root.Qualified())
}
