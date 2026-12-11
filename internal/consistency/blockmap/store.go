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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/pkg/config"
)

// metadataTable has one row per table with a block list.
const metadataTable = "ace_blockmap_metadata"

// blockTableBase returns the name of the block table of schema.table in the
// schema of blockmap. It comes from a hash of the two names, so two tables
// never share a block table, whatever their names and their length.
func blockTableBase(schema, table string) string {
	sum := sha256.Sum256([]byte(schema + "\x00" + table))
	return "bm_" + hex.EncodeToString(sum[:12])
}

// blockTableName returns the quoted name of the block table of schema.table.
func blockTableName(schema, table string) string {
	return pgx.Identifier{config.Get().BlockMap.SchemaName(), blockTableBase(schema, table)}.Sanitize()
}

// keyColumn is a key column of a table: its name, its type with type
// modifier, and the COLLATE clause of its collation, or "".
type keyColumn struct {
	name    string
	typ     string
	collate string
}

// readKeyColumns returns the key columns of the table with the oid oid, in
// the order of key. schema and table name the table in errors.
func readKeyColumns(ctx context.Context, db queries.DBQuerier, oid uint32, schema, table string, key []string) ([]keyColumn, error) {
	rows, err := db.Query(ctx, `
		SELECT a.attname,
			pg_catalog.format_type(a.atttypid, a.atttypmod),
			CASE WHEN a.attcollation <> 0 THEN
				'COLLATE ' || pg_catalog.quote_ident(cn.nspname) || '.' || pg_catalog.quote_ident(co.collname)
			ELSE '' END
		FROM pg_catalog.pg_attribute a
			LEFT JOIN pg_catalog.pg_collation co ON co.oid = a.attcollation
			LEFT JOIN pg_catalog.pg_namespace cn ON cn.oid = co.collnamespace
		WHERE a.attrelid = $1
			AND a.attname = ANY ($2) AND NOT a.attisdropped`, oid, key)
	if err != nil {
		return nil, fmt.Errorf("failed to read the key columns of %s.%s: %w", schema, table, err)
	}
	byName := map[string]keyColumn{}
	for rows.Next() {
		var c keyColumn
		if err := rows.Scan(&c.name, &c.typ, &c.collate); err != nil {
			rows.Close()
			return nil, err
		}
		byName[c.name] = c
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	cols := make([]keyColumn, len(key))
	for i, k := range key {
		c, ok := byName[k]
		if !ok {
			return nil, fmt.Errorf("key column %s of %s.%s not found", k, schema, table)
		}
		cols[i] = c
	}
	return cols, nil
}

// startCols returns "s_1, s_2, ..." for n key columns, each with suffix.
func startCols(n int, suffix string) string {
	parts := make([]string, n)
	for i := range parts {
		parts[i] = fmt.Sprintf("s_%d%s", i+1, suffix)
	}
	return strings.Join(parts, ", ")
}

// endCols returns "e_1, e_2, ..." for n key columns.
func endCols(n int) string {
	parts := make([]string, n)
	for i := range parts {
		parts[i] = fmt.Sprintf("e_%d", i+1)
	}
	return strings.Join(parts, ", ")
}

// joinComma joins parts with ", ".
func joinComma(parts []string) string {
	return strings.Join(parts, ", ")
}
