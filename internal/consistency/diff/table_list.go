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
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/internal/consistency/schema"
	auth "github.com/pgedge/ace/internal/infra/db"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/logger"
)

// tableSource returns the trees of the tables that the user selected on one
// node. listed is false when the node has nothing to select from, such as no
// copy of the replication set.
type tableSource func(pool *pgxpool.Pool, node string) (trees []*queries.RelationTree, listed bool, err error)

// nodeTables has the tables of one node.
type nodeTables struct {
	node string
	// listed is true when the node gave a list of tables, and inList has
	// the tables of the list.
	listed bool
	inList map[queries.QualifiedName]bool
	// absent has the tables of the lists of other nodes that this node
	// does not have at all.
	absent map[queries.QualifiedName]bool
}

// compareTablesByName orders tables by schema and name.
func compareTablesByName(a, b queries.QualifiedName) int {
	return cmp.Or(strings.Compare(a.Schema, b.Schema), strings.Compare(a.Name, b.Name))
}

// findTables asks source for the tables that the user selected on each node
// and sets the tables to compare and the tables that some nodes do not have.
// skip has the tables that the user asked to leave out.
//
// With storing, every table is replaced with the tables of its tree that
// store rows, also in skip: the name of a partitioned table then stands for
// its partitions, and the name of an inheritance parent for the parent and
// its descendants. Without storing, a table stands for itself.
//
// found is false when no node has a table to compare.
func (c *TableSetCommand) findTables(source tableSource, skip []queries.QualifiedName, storing bool) (found bool, err error) {
	tablesOf := func(tree *queries.RelationTree) []queries.QualifiedName {
		if !storing {
			if tree.Root.RelKind != "r" && tree.Root.RelKind != "p" {
				return nil
			}
			return []queries.QualifiedName{{Schema: tree.Root.Schema, Name: tree.Root.Name}}
		}
		leaves := tree.HeapLeaves()
		tables := make([]queries.QualifiedName, len(leaves))
		for i, l := range leaves {
			tables[i] = queries.QualifiedName{Schema: l.Schema, Name: l.Name}
		}
		return tables
	}

	c.skip = make(map[queries.QualifiedName]bool)
	for _, t := range skip {
		c.skip[t] = true
	}
	pools := make([]*pgxpool.Pool, 0, len(c.ClusterNodes))
	defer func() {
		for _, p := range pools {
			p.Close()
		}
	}()
	nodes := make([]nodeTables, 0, len(c.ClusterNodes))
	union := make(map[queries.QualifiedName]bool)
	for _, nodeInfo := range c.ClusterNodes {
		name := nodeInfo["Name"].(string)
		pool, err := auth.GetClusterNodeConnection(c.Ctx, c.nodeConnInfo(nodeInfo), c.connOpts())
		if err != nil {
			return false, fmt.Errorf("could not connect to node %s: %w", name, err)
		}
		pools = append(pools, pool)

		trees, listed, err := source(pool, name)
		if err != nil {
			return false, err
		}
		n := nodeTables{node: name, listed: listed, inList: make(map[queries.QualifiedName]bool)}
		foreign := make(map[string]bool)
		for _, tree := range trees {
			for _, t := range tablesOf(tree) {
				n.inList[t] = true
				union[t] = true
			}
			for _, f := range tree.ForeignRelations() {
				foreign[f] = true
			}
		}
		if len(foreign) > 0 {
			logger.Info("Skipping %d foreign table(s) on node %s: %s", len(foreign), name,
				strings.Join(slices.Sorted(maps.Keys(foreign)), ", "))
		}
		nodes = append(nodes, n)

		skipTrees, err := queries.GetRelationTrees(c.Ctx, pool, skip)
		if err != nil {
			return false, fmt.Errorf("could not look up the tables to skip on node %s: %w", name, err)
		}
		for _, tree := range skipTrees {
			if tree == nil {
				continue
			}
			for _, t := range tablesOf(tree) {
				c.skip[t] = true
			}
		}
	}

	// A node can have a table that is not in its list, for example a table
	// outside its copy of the replication set or a detached partition.
	for i := range nodes {
		n := &nodes[i]
		n.absent = make(map[queries.QualifiedName]bool)
		var check []queries.QualifiedName
		for t := range union {
			if !n.inList[t] {
				check = append(check, t)
			}
		}
		trees, err := queries.GetRelationTrees(c.Ctx, pools[i], check)
		if err != nil {
			return false, fmt.Errorf("could not look up the tables of the other nodes on node %s: %w", n.node, err)
		}
		for j, tree := range trees {
			if tree == nil || !slices.Contains(tablesOf(tree), check[j]) {
				n.absent[check[j]] = true
			}
		}
	}

	tables, missing := splitTables(union, nodes)
	c.tableList = tables
	// A table that the user asked to leave out is not an object of the run,
	// so it is not reported as missing either.
	c.missingTables = slices.DeleteFunc(missing, func(m MissingTableInfo) bool { return c.skip[m.name] })
	return len(union) > 0, c.quoteMissing(pools)
}

// splitTables returns the tables of union, the tables of all lists, that the
// run compares, and those that are not found on every node, both ordered by
// name. A table that some nodes do not have at all is missing from them and is
// not compared. A table that every node has is compared; when some of the
// nodes that gave a list do not have it in the list, it is also missing from
// the lists of these nodes.
func splitTables(union map[queries.QualifiedName]bool, nodes []nodeTables) (tables []queries.QualifiedName, missing []MissingTableInfo) {
	for _, t := range slices.SortedFunc(maps.Keys(union), compareTablesByName) {
		absent := slices.ContainsFunc(nodes, func(n nodeTables) bool { return n.absent[t] })
		if !absent {
			tables = append(tables, t)
		}
		m := MissingTableInfo{name: t}
		for _, n := range nodes {
			has := n.inList[t]
			if absent {
				has = !n.absent[t]
			} else if !n.listed {
				continue
			}
			if has {
				m.PresentOn = append(m.PresentOn, n.node)
			} else {
				m.MissingFrom = append(m.MissingFrom, n.node)
			}
		}
		if len(m.MissingFrom) > 0 {
			missing = append(missing, m)
		}
	}
	return tables, missing
}

// quoteMissing sets the names of the missing tables for the report. The names
// are written as PostgreSQL writes them, with quotes where they need them, so
// that schema."odd.name" is not ambiguous. Every node writes a name in the same
// way, so the first one is asked. If it cannot answer, the names have no
// quotes.
func (c *TableSetCommand) quoteMissing(pools []*pgxpool.Pool) error {
	if len(c.missingTables) == 0 {
		return nil
	}
	names := make([]string, 0, 2*len(c.missingTables))
	for _, m := range c.missingTables {
		names = append(names, m.name.Schema, m.name.Name)
	}
	quotedOf, err := queries.QuoteIdentifiers(c.Ctx, pools[0], names)
	if err != nil {
		if cause := stopCause(c.Ctx); cause != nil {
			return cause
		}
		logger.Debug("could not quote the names of the missing tables: %v", err)
	}
	for i := range c.missingTables {
		m := &c.missingTables[i]
		m.Table = schema.Qualify(quotedOf, m.name.Schema, m.name.Name)
	}
	return nil
}

// connOpts returns the options of the connections that find the tables.
func (c *TableSetCommand) connOpts() auth.ConnectionOptions {
	return auth.ConnectionOptions{PoolSize: c.MaxConnections}
}

// nodeConnInfo returns the connection details of nodeInfo with the database
// credentials of the command.
func (c *TableSetCommand) nodeConnInfo(nodeInfo map[string]any) map[string]any {
	info := make(map[string]any)
	maps.Copy(info, nodeInfo)
	utils.ApplyDatabaseCredentials(info, c.Database)
	if portVal, ok := info["Port"]; ok {
		if portFloat, isFloat := portVal.(float64); isFloat {
			info["Port"] = strconv.Itoa(int(portFloat))
		}
	}
	return info
}
