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
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/pgedge/ace/db/queries"
)

// tableInfo is what blockmap needs to know about the table of a task. The
// columns, the key and the key types are the same on every node.
type tableInfo struct {
	schema, table string
	cols, key     []string
	keyCols       []keyColumn
	// castTypes and forms are per node.
	castTypes map[string]map[string]string
	forms     map[string]queries.HashForm
	// basis is the encoding that the hashes of the nodes are computed in.
	basis string
	// orders are the collation orders of the columns, from the first node.
	orders map[string]string
	// shapes are the shapes of the table, per node.
	shapes map[string]queries.TableShape
	// oids are the oids of the table, per node.
	oids map[string]uint32
	// blockSize is the target number of rows of a block of the block list,
	// 0 if the size of a block does not matter. Only a table read with its
	// block list has it.
	blockSize int64
}

// splitTableName returns the schema and the table of "schema.table".
func splitTableName(qualified string) (string, string, error) {
	parts := strings.Split(qualified, ".")
	if len(parts) != 2 {
		return "", "", fmt.Errorf("table name %s must be of form 'schema.table_name'", qualified)
	}
	for _, p := range parts {
		if err := queries.SanitiseIdentifier(p); err != nil {
			return "", "", err
		}
	}
	return parts[0], parts[1], nil
}

// nodeTable is what one node tells about a table.
type nodeTable struct {
	oid       uint32
	cols, key []string
	keyCols   []keyColumn
	castTypes map[string]string
	encoding  string
	orders    map[string]string
	// notBase are the columns whose type, also through a domain, is not a
	// base type or is an array.
	notBase []string
	shape   queries.TableShape
}

// loadTable reads the table schema.table on every node and checks that the
// nodes agree on its columns, its key and the types and collations of its
// key. basis is the basis encoding of the hashes; an empty basis means the
// basis that fits the server encodings of the nodes.
func loadTable(ctx context.Context, nodes []*nodeState, schema, table, basis string) (*tableInfo, error) {
	info := &tableInfo{
		schema: schema, table: table,
		castTypes: map[string]map[string]string{},
		shapes:    map[string]queries.TableShape{},
		oids:      map[string]uint32{},
	}
	encodings := map[string]string{}
	for _, n := range nodes {
		err := pgx.BeginTxFunc(ctx, n.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
			nt, err := readNodeTable(ctx, tx, schema, table)
			if err != nil {
				return err
			}
			encodings[n.name] = nt.encoding
			info.oids[n.name] = nt.oid
			return info.addNode(n.name, nt)
		})
		if err != nil {
			return nil, fmt.Errorf("node %s: %w", n.name, err)
		}
	}
	var err error
	if info.basis, info.forms, _, err = queries.HashForms(encodings, basis); err != nil {
		return nil, err
	}
	return info, nil
}

// readNodeTable reads schema.table on one node, in tx, which must be a
// repeatable read transaction. Every query reads the catalog in the
// snapshot of tx, so all of them see the same table under the name, even
// if tables are renamed after the snapshot. A cast of a name to regclass
// finds the name in the current catalog, not in this snapshot: no query
// here may use one.
func readNodeTable(ctx context.Context, tx pgx.Tx, schema, table string) (*nodeTable, error) {
	oid, err := tableOID(ctx, tx, schema, table)
	if err != nil {
		return nil, err
	}
	if err := checkPlainTable(ctx, tx, oid, schema, table); err != nil {
		return nil, err
	}
	nt := &nodeTable{oid: oid}
	if err := nt.readColumns(ctx, tx, schema, table); err != nil {
		return nil, err
	}
	if err := nt.readKey(ctx, tx, schema, table); err != nil {
		return nil, err
	}
	for _, k := range nt.key {
		if slices.Contains(nt.notBase, k) {
			return nil, fmt.Errorf("the key column %s of %s.%s is of an enum, composite, range or array type, "+
				"also through a domain; blockmap supports only key columns of base types", k, schema, table)
		}
	}
	return nt, nil
}

// readColumns reads the columns, the cast types, the shape, the collation
// orders and the columns that are not of a base type of schema.table, and
// the server encoding, in tx.
func (nt *nodeTable) readColumns(ctx context.Context, tx pgx.Tx, schema, table string) error {
	var err error
	if nt.cols, _, err = queries.GetColumns(ctx, tx, schema, table); err != nil {
		return err
	}
	if nt.castTypes, err = queries.GetCastTypes(ctx, tx, schema, table); err != nil {
		return err
	}
	if nt.shape, err = queries.GetTableShape(ctx, tx, schema, table); err != nil {
		return err
	}
	if nt.orders, err = queries.GetCollationOrders(ctx, tx, schema, table); err != nil {
		return err
	}
	if err := nt.readNotBase(ctx, tx); err != nil {
		return err
	}
	nt.encoding, err = queries.ServerEncoding(ctx, tx)
	return err
}

// notBaseSQL is the query of the columns of the table with the oid $1 whose
// type, after all domains, is not a base type or is an array.
const notBaseSQL = `WITH RECURSIVE col(attname, typid) AS (
		SELECT a.attname, a.atttypid FROM pg_catalog.pg_attribute a
		WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped
		UNION ALL
		SELECT col.attname, t.typbasetype
		FROM col JOIN pg_catalog.pg_type t ON t.oid = col.typid
		WHERE t.typtype = 'd'
	)
	SELECT col.attname FROM col JOIN pg_catalog.pg_type t ON t.oid = col.typid
	WHERE t.typtype <> 'd' AND (t.typtype <> 'b' OR t.typcategory = 'A')`

// readNotBase notes each column whose type, also through a domain, is not a
// base type or is an array, such as an enum, a composite or a range type.
// The order of such a type can depend on more than its collation, and
// blockmap does not compare it between nodes.
func (nt *nodeTable) readNotBase(ctx context.Context, tx pgx.Tx) error {
	rows, err := tx.Query(ctx, notBaseSQL, nt.oid)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var col string
		if err := rows.Scan(&col); err != nil {
			return err
		}
		nt.notBase = append(nt.notBase, col)
	}
	return rows.Err()
}

// readKey reads the primary key of schema.table and its key columns, in tx.
func (nt *nodeTable) readKey(ctx context.Context, tx pgx.Tx, schema, table string) error {
	var err error
	if nt.key, err = queries.GetPrimaryKey(ctx, tx, schema, table); err != nil {
		return err
	}
	if len(nt.key) == 0 {
		return fmt.Errorf("%s.%s has no primary key", schema, table)
	}
	nt.keyCols, err = readKeyColumns(ctx, tx, nt.oid, schema, table, nt.key)
	return err
}

// tableOID returns the oid of schema.table, or an error if it does not
// exist. It reads pg_class in the snapshot of tx.
func tableOID(ctx context.Context, tx pgx.Tx, schema, table string) (uint32, error) {
	var oid uint32
	err := tx.QueryRow(ctx, tableOIDSQL, schema, table).Scan(&oid)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, fmt.Errorf("table %s.%s not found", schema, table)
	}
	if err != nil {
		return 0, fmt.Errorf("failed to find table %s.%s: %w", schema, table, err)
	}
	return oid, nil
}

// checkPlainTable returns an error if the table schema.table with the oid
// oid is not a plain table.
func checkPlainTable(ctx context.Context, tx pgx.Tx, oid uint32, schema, table string) error {
	tree, err := queries.GetRelationTree(ctx, tx, schema, table)
	if err != nil {
		return err
	}
	if tree == nil {
		return fmt.Errorf("table %s.%s not found", schema, table)
	}
	if reason := tree.UnsupportedReason(); reason != "" {
		return fmt.Errorf("%s.%s %s", schema, table, reason)
	}
	if tree.Root.RelKind != "r" || len(tree.Descendants) > 0 {
		return fmt.Errorf("%s.%s is not a plain table; blockmap supports only plain tables", schema, table)
	}
	var persistence string
	if err := tx.QueryRow(ctx, persistenceSQL, oid).Scan(&persistence); err != nil {
		return err
	}
	if persistence != "p" {
		return fmt.Errorf("%s.%s is an unlogged or temporary table; blockmap supports only logged tables, "+
			"because only their changes are in the WAL", schema, table)
	}
	return nil
}

// persistenceSQL is the query of the persistence of the table with the oid
// $1: "p" for a logged table.
const persistenceSQL = `SELECT c.relpersistence::text FROM pg_catalog.pg_class c
	WHERE c.oid = $1`

// addNode adds what node tells about the table to info. The columns, the key,
// the types and collations of the key and the order of the key collations
// must be the same as on the nodes before. Blocks are cut in the order of
// the key on one node, so another order on another node would put a key in
// another block.
func (info *tableInfo) addNode(node string, nt *nodeTable) error {
	if info.cols == nil {
		info.cols, info.key, info.keyCols, info.orders = nt.cols, nt.key, nt.keyCols, nt.orders
	} else if !slices.Equal(nt.cols, info.cols) || !slices.Equal(nt.key, info.key) {
		return fmt.Errorf("the columns or the primary key of %s.%s differ between nodes", info.schema, info.table)
	} else if !slices.Equal(nt.keyCols, info.keyCols) || !info.sameKeyCastTypes(nt.castTypes) {
		return fmt.Errorf("the types or collations of the key of %s.%s differ between nodes", info.schema, info.table)
	} else if col := orderDiffers(info.key, info.orders, nt.orders); col != "" {
		return fmt.Errorf("the key column %s of %s.%s is ordered in another way on node %s", col, info.schema, info.table, node)
	}
	info.castTypes[node] = nt.castTypes
	info.shapes[node] = nt.shape
	return nil
}

// sameKeyCastTypes reports whether the key columns have the cast types of
// castTypes on the nodes added before. A key column of a domain has the
// base type of the domain as its cast type, so two domains of the same
// name over other types differ here.
func (info *tableInfo) sameKeyCastTypes(castTypes map[string]string) bool {
	for _, prev := range info.castTypes {
		for _, k := range info.key {
			if prev[k] != castTypes[k] {
				return false
			}
		}
		return true
	}
	return true
}

// orderDiffers returns the first key column whose collation order differs
// between a and b, or "".
func orderDiffers(key []string, a, b map[string]string) string {
	for _, k := range key {
		if a[k] != b[k] {
			return k
		}
	}
	return ""
}

// checkKey returns ErrStaleBlockList if key, the primary key of the table
// of rel on node, is not the key of the block list: other columns, another
// order or other types. The blocks of a change cannot be found then.
func (info *tableInfo) checkKey(node string, rel *pglogrepl.RelationMessage, key *tableKey) error {
	names := make([]string, len(key.pos))
	for i, p := range key.pos {
		names[i] = rel.Columns[p].Name
	}
	if slices.Equal(names, info.key) && slices.Equal(key.castTypes, info.keyCastTypes(node)) {
		return nil
	}
	return fmt.Errorf("%w: the primary key of %s.%s on node %s is now (%s), and its block list was built for (%s); "+
		"run blockmap build again", ErrStaleBlockList, info.schema, info.table, node,
		strings.Join(names, ", "), strings.Join(info.key, ", "))
}

// keyCastTypes returns the cast type of each key column on node, in key
// order.
func (info *tableInfo) keyCastTypes(node string) []string {
	out := make([]string, len(info.key))
	for i, k := range info.key {
		out[i] = info.castTypes[node][k]
	}
	return out
}
