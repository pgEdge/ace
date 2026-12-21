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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/pgedge/ace/pkg/config"
)

// The functions of this file build the SQL text of blockmap. Every name in
// the text is quoted with pgx.Identifier, and every value is a bound
// parameter. The only literals are the comments of the schema and of the
// tables of blockmap, constants without quote characters.

// schemaIdent returns the quoted schema of blockmap.
func schemaIdent() string {
	return pgx.Identifier{config.Get().BlockMap.SchemaName()}.Sanitize()
}

// initSchemaSQL returns the statements that create the schema of blockmap,
// mark it, close it to PUBLIC and create its CDC metadata table and the
// metadata table of the block lists.
func initSchemaSQL() []string {
	sch := schemaIdent()
	return []string{
		"CREATE SCHEMA " + sch,
		"COMMENT ON SCHEMA " + sch + " IS '" + schemaComment + "'",
		"REVOKE ALL ON SCHEMA " + sch + " FROM PUBLIC",
		`CREATE TABLE ` + sch + `.ace_cdc_metadata (
			publication_name text PRIMARY KEY,
			slot_name text NOT NULL
		)`,
		fmt.Sprintf(metadataDDL, sch),
		"COMMENT ON TABLE " + metadataTableName() + " IS '" + metadataLayout + "'",
	}
}

// metadataDDL is the definition of the metadata table of the block lists.
// %s is the quoted schema of blockmap. generation is the generation of the
// block list, and prev_generation the generation that a split of blocks
// started from, or NULL after a build. block_size is the target number of
// rows of a block; 0 means that the size of a block does not matter.
const metadataDDL = `CREATE TABLE %s.` + metadataTable + ` (
	schema_name text NOT NULL,
	table_name text NOT NULL,
	generation timestamptz NOT NULL,
	prev_generation timestamptz,
	key text[] NOT NULL,
	block_size bigint NOT NULL CHECK (block_size >= 0),
	block_table text NOT NULL,
	hash_version int NOT NULL,
	hash_basis text NOT NULL,
	shape jsonb NOT NULL,
	PRIMARY KEY (schema_name, table_name)
)`

// metadataLayout is the comment of the metadata table. It names the layout
// of the table by a hash of its definition, taken before the schema name is
// inserted, so any change of the definition gives a new layout, and the
// schema name does not change it.
var metadataLayout = layoutMark("metadata", metadataDDL)

// layoutMark returns the comment of a table of blockmap of the kind kind
// with the definition ddl: a short hash of the definition.
func layoutMark(kind, ddl string) string {
	sum := sha256.Sum256([]byte(ddl))
	return "ace blockmap " + kind + ", layout " + hex.EncodeToString(sum[:4])
}

// metadataLayoutSQL is the query of the comment of the metadata table in
// the schema $1.
const metadataLayoutSQL = `SELECT pg_catalog.obj_description(
	pg_catalog.to_regclass(pg_catalog.format('%I.%I', $1::text, '` + metadataTable + `')), 'pg_class')`

// revokeRoleSQL returns the statement that takes all privileges on the
// schema sch from role.
func revokeRoleSQL(sch, role string) string {
	return "REVOKE ALL ON SCHEMA " + pgx.Identifier{sch}.Sanitize() + " FROM " + pgx.Identifier{role}.Sanitize()
}

// insertCDCMetadataSQL returns the statement that records the publication
// $1 and the slot $2 of blockmap.
func insertCDCMetadataSQL() string {
	return `INSERT INTO ` + schemaIdent() + `.ace_cdc_metadata (publication_name, slot_name) VALUES ($1, $2)`
}

// cdcRecordSQL returns the query that reads the publication and the slot
// that blockmap init recorded.
func cdcRecordSQL() string {
	return "SELECT publication_name, slot_name FROM " + schemaIdent() + ".ace_cdc_metadata"
}

// dropSchemaSQL returns the statement that drops the schema of blockmap.
func dropSchemaSQL() string {
	return "DROP SCHEMA IF EXISTS " + schemaIdent() + " CASCADE"
}

// createPublicationSQL returns the statement that creates the publication
// pub with no tables.
func createPublicationSQL(pub string) string {
	return "CREATE PUBLICATION " + pgx.Identifier{pub}.Sanitize()
}

// dropPublicationSQL returns the statement that drops the publication pub.
func dropPublicationSQL(pub string) string {
	return "DROP PUBLICATION IF EXISTS " + pgx.Identifier{pub}.Sanitize()
}

// dropSlotSQL drops the replication slot $1 if it exists. It fails if a
// process uses the slot.
const dropSlotSQL = `SELECT pg_catalog.pg_drop_replication_slot(slot_name)
	FROM pg_catalog.pg_replication_slots WHERE slot_name = $1`

// metadataTableName returns the quoted metadata table of blockmap.
func metadataTableName() string {
	return schemaIdent() + "." + metadataTable
}

// inPublicationSQL tells whether the table $2.$3 is in the publication $1.
const inPublicationSQL = `SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_publication_tables
	WHERE pubname = $1 AND schemaname = $2 AND tablename = $3)`

// dropFromPublicationSQL returns the statement that takes schema.table out
// of the publication pub.
func dropFromPublicationSQL(pub, schema, table string) string {
	return "ALTER PUBLICATION " + pgx.Identifier{pub}.Sanitize() + " DROP TABLE " + pgx.Identifier{schema, table}.Sanitize()
}

// dropBlockTableSQL returns the statement that drops the block table of
// schema.table.
func dropBlockTableSQL(schema, table string) string {
	return "DROP TABLE IF EXISTS " + blockTableName(schema, table)
}

// deleteMetadataSQL returns the statement that deletes the metadata row of
// the table $1.$2.
func deleteMetadataSQL() string {
	return "DELETE FROM " + metadataTableName() + " WHERE schema_name = $1 AND table_name = $2"
}

// upsertMetadataSQL returns the statement that stores the metadata row of a
// built table: $1 schema, $2 table, $3 generation, $4 key, $5 target block
// size, $6 block table, $7 hash version, $8 hash basis, $9 shape of the
// table on the node. A build starts no split, so prev_generation is NULL.
func upsertMetadataSQL() string {
	return `INSERT INTO ` + metadataTableName() + `
		(schema_name, table_name, generation, prev_generation, key, block_size,
			block_table, hash_version, hash_basis, shape)
		VALUES ($1, $2, $3, NULL, $4, $5, $6, $7, $8, $9)
		ON CONFLICT (schema_name, table_name) DO UPDATE SET
			generation = EXCLUDED.generation, prev_generation = NULL, key = EXCLUDED.key,
			block_size = EXCLUDED.block_size, block_table = EXCLUDED.block_table,
			hash_version = EXCLUDED.hash_version, hash_basis = EXCLUDED.hash_basis,
			shape = EXCLUDED.shape`
}

// A block is known by its start: the start bounds of a block list are
// unique, and the end of a block is the start of the next block in key
// order. The first block has an open start, NULL in all start columns, and
// the last block has no end. Every block list is read in key order, with
// the open start first.

// insertBlocksSQL returns the statement that adds blocks to the block table
// of the table. $1... are one text array per start column, then comes an
// array of hashes.
func insertBlocksSQL(info *tableInfo) string {
	n := len(info.key)
	var unnest, alias, sel []string
	for k := 0; k < n; k++ {
		unnest = append(unnest, fmt.Sprintf("$%d::text[]", k+1))
		alias = append(alias, fmt.Sprintf("s_%d", k+1))
		sel = append(sel, fmt.Sprintf("u.s_%d::%s", k+1, info.keyCols[k].typ))
	}
	unnest = append(unnest, fmt.Sprintf("$%d::bytea[]", n+1))
	alias = append(alias, "h")
	return `INSERT INTO ` + blockTableName(info.schema, info.table) + ` (` + startListSQL(n, "", "") + `, hash)
		SELECT ` + joinComma(sel) + `, u.h FROM unnest(` + joinComma(unnest) + `) AS u(` + joinComma(alias) + `)`
}

// startTextSQL returns "a.s_1::text, a.s_2::text, ..." for n key columns
// of the block table with the alias a: the start of a block as text.
func startTextSQL(n int, a string) string {
	return startListSQL(n, a, "::text")
}

// startListSQL returns "a.s_1, a.s_2, ..." for n key columns of the block
// table with the alias a, with each column followed by suffix. With an
// empty alias the columns have no alias.
func startListSQL(n int, a, suffix string) string {
	if a != "" {
		a += "."
	}
	parts := make([]string, n)
	for i := range parts {
		parts[i] = fmt.Sprintf("%ss_%d%s", a, i+1, suffix)
	}
	return strings.Join(parts, ", ")
}

// startRowSQL returns "(a.s_1, a.s_2, ...)" for n key columns of the block
// table with the alias a.
func startRowSQL(n int, a string) string {
	return "(" + startListSQL(n, a, "") + ")"
}

// keyOrderSQL returns the ORDER BY list of the block table with the alias
// a in key order, with the open start first.
func keyOrderSQL(n int, a string) string {
	return startListSQL(n, a, " NULLS FIRST")
}

// paramRowSQL returns a row of the parameters $first, $first+1, ... with
// the types and the collations of the key columns of the table, for a start
// given as text.
func paramRowSQL(info *tableInfo, first int) string {
	parts := make([]string, len(info.keyCols))
	for i, c := range info.keyCols {
		parts[i] = strings.TrimSpace(fmt.Sprintf("$%d::text::%s %s", first+i, c.typ, c.collate))
	}
	return "(" + strings.Join(parts, ", ") + ")"
}

// blockCondSQL returns the condition that selects the block of the table
// with the alias a that starts at start, and the parameters of the
// condition. The parameters are numbered from first. A nil start is the
// open start of the first block. NULL is never equal to NULL, so the open
// start is found with IS NULL, which also uses the index on the start. The
// first start column alone is enough: the block table lets a start be NULL
// in all its columns or in none.
func blockCondSQL(info *tableInfo, a string, start []string, first int) (string, []any) {
	if start == nil {
		return a + ".s_1 IS NULL", nil
	}
	return startRowSQL(len(info.key), a) + " = " + paramRowSQL(info, first), startArgs(start)
}

// startArgs returns the parameters of a start given as text.
func startArgs(start []string) []any {
	args := make([]any, len(start))
	for i, v := range start {
		args[i] = v
	}
	return args
}

// dirtyBlocksSQL returns the query of the starts of the dirty blocks of the
// table after pos, in key order, and its parameters. The last parameter is
// the largest number of blocks, or NULL for all of them.
func dirtyBlocksSQL(info *tableInfo, pos blockPos, limit any) (string, []any) {
	n := len(info.key)
	cond := "b.dirty"
	var args []any
	switch {
	case !pos.set:
	case pos.start == nil:
		// A row comparison with NULL is never true, so the blocks after the
		// open start are the blocks with a start.
		cond += " AND b.s_1 IS NOT NULL"
	default:
		cond += " AND " + startRowSQL(n, "b") + " > " + paramRowSQL(info, 1)
		args = startArgs(pos.start)
	}
	args = append(args, limit)
	return `SELECT ` + startTextSQL(n, "b") + ` FROM ` + blockTableName(info.schema, info.table) + ` b
		WHERE ` + cond + ` ORDER BY ` + keyOrderSQL(n, "b") + fmt.Sprintf(" LIMIT $%d", len(args)), args
}

// lockDirtyBlockSQL returns the query that locks the block of the table
// that starts at start, if it is dirty and no other session holds it, and
// gives the start of the next block as text, all NULL for the last block.
// It also returns the parameters of the query.
func lockDirtyBlockSQL(info *tableInfo, start []string) (string, []any) {
	return blockAndNextSQL(info, start, " AND b.dirty FOR UPDATE OF b SKIP LOCKED")
}

// blockEndSQL returns the query of the start of the block after the block
// of the table that starts at start, as text, all NULL for the last block,
// and its parameters. It gives no row when no block starts at start.
func blockEndSQL(info *tableInfo, start []string) (string, []any) {
	return blockAndNextSQL(info, start, "")
}

// blockAndNextSQL returns the query of the start of the block after the
// block of the table that starts at start, as text, all NULL for the last
// block, and its parameters. tail is added after the condition of the
// query.
func blockAndNextSQL(info *tableInfo, start []string, tail string) (string, []any) {
	n := len(info.key)
	bt := blockTableName(info.schema, info.table)
	cond, args := blockCondSQL(info, "b", start, 1)
	after := startRowSQL(n, "x") + " > " + startRowSQL(n, "b")
	if start == nil {
		after = "x.s_1 IS NOT NULL"
	}
	return `SELECT ` + startTextSQL(n, "nx") + ` FROM ` + bt + ` b
		LEFT JOIN LATERAL (SELECT ` + startListSQL(n, "x", "") + ` FROM ` + bt + ` x
			WHERE ` + after + ` ORDER BY ` + keyOrderSQL(n, "x") + ` LIMIT 1) nx ON true
		WHERE ` + cond + tail, args
}

// storeHashSQL returns the statement that stores the hash $1 of the block
// of the table that starts at start and clears its dirty flag, and its
// parameters after the hash.
func storeHashSQL(info *tableInfo, start []string) (string, []any) {
	cond, args := blockCondSQL(info, "b", start, 2)
	return `UPDATE ` + blockTableName(info.schema, info.table) + ` b SET hash = $1, dirty = false WHERE ` + cond, args
}

// markDifferingSQL returns the statement that marks dirty the block of the
// table that starts at start, unless the block is dirty already or another
// session holds it, and its parameters.
func markDifferingSQL(info *tableInfo, start []string) (string, []any) {
	bt := blockTableName(info.schema, info.table)
	cond, args := blockCondSQL(info, "s", start, 1)
	return `UPDATE ` + bt + ` b SET dirty = true WHERE b.ctid = (SELECT s.ctid FROM ` + bt + ` s
		WHERE ` + cond + ` AND NOT s.dirty FOR UPDATE SKIP LOCKED)`, args
}

// dirtyShareSQL returns the query of the number of dirty blocks and of all
// blocks of the table.
func dirtyShareSQL(info *tableInfo) string {
	bt := blockTableName(info.schema, info.table)
	return `SELECT (SELECT count(*) FROM ` + bt + ` WHERE dirty), (SELECT count(*) FROM ` + bt + `)`
}

// tableOIDSQL is the query of the oid of the table $1.$2.
const tableOIDSQL = `SELECT c.oid FROM pg_catalog.pg_class c
	JOIN pg_catalog.pg_namespace s ON s.oid = c.relnamespace
	WHERE s.nspname = $1 AND c.relname = $2`

// tableNameSQL is the query of the schema and the name of the table with the
// oid $1.
const tableNameSQL = `SELECT s.nspname, c.relname FROM pg_catalog.pg_class c
	JOIN pg_catalog.pg_namespace s ON s.oid = c.relnamespace
	WHERE c.oid = $1`

// slotFlushSQL is the query of the confirmed position of the slot $1.
const slotFlushSQL = `SELECT confirmed_flush_lsn::text FROM pg_catalog.pg_replication_slots WHERE slot_name = $1`

// listStateSQL returns the query of the hash version, the hash basis and
// the shape of the table $1.$2 that its block list was built for, and of
// the comment of its block table in the schema $3.
func listStateSQL() string {
	return `SELECT hash_version, hash_basis, shape, block_size,
			pg_catalog.obj_description(pg_catalog.to_regclass(pg_catalog.format('%I.%I', $3::text, block_table)), 'pg_class')
		FROM ` + metadataTableName() + `
		WHERE schema_name = $1 AND table_name = $2`
}

// blockListsSQL returns the query of one text that names every block list
// by its table and the oid of its block table. A build creates the block
// table again, so it gives a new oid, and a change of the structure
// keeps it. $1 is the schema of blockmap.
func blockListsSQL() string {
	return `SELECT coalesce(string_agg(format('%I.%I %s', schema_name, table_name,
			pg_catalog.to_regclass(pg_catalog.format('%I.%I', $1::text, block_table))::oid),
		', ' ORDER BY schema_name, table_name), '') FROM ` + metadataTableName()
}

// builtTablesSQL returns the query of the tables with a block list.
func builtTablesSQL() string {
	return `SELECT schema_name || '.' || table_name FROM ` + metadataTableName() + ` ORDER BY 1`
}

// generationSQL returns the query of the generation of the block list of
// the table $1.$2.
func generationSQL() string {
	return `SELECT generation FROM ` + metadataTableName() + ` WHERE schema_name = $1 AND table_name = $2`
}

// generationsSQL returns the query of the generation and the previous
// generation of the block list of the table $1.$2.
func generationsSQL() string {
	return `SELECT generation, prev_generation FROM ` + metadataTableName() + ` WHERE schema_name = $1 AND table_name = $2`
}

// blockListSQL returns the query of the blocks of the table $1.$2, in key
// order: in each row the generation of the block list, the start as text,
// the hash and the dirty flag of a block. A build stores the blocks and the
// generation in one transaction, and the query reads both in one snapshot,
// so the generation is the one of the blocks that it returns. The
// generation is NULL when the table has no row in the metadata.
func blockListSQL(info *tableInfo) string {
	n := len(info.key)
	return `SELECT (` + generationSQL() + `), ` + startTextSQL(n, "b") + `, b.hash, b.dirty FROM ` +
		blockTableName(info.schema, info.table) + ` b ORDER BY ` + keyOrderSQL(n, "b")
}

// createObjectsSQL returns the statements that create the block table of
// schema.table again, with its comment. The block table has one row per
// block: the start of its key range in typed columns with the collation of
// the key, its hash, and whether it changed after the hash. The start of a
// block is NULL in all its columns or in none.
func createObjectsSQL(schema, table string, cols []keyColumn) []string {
	bt := blockTableName(schema, table)
	return []string{
		"DROP TABLE IF EXISTS " + bt,
		blockTableSQL(bt, cols),
		"COMMENT ON TABLE " + bt + " IS '" + blockTableLayout + "'",
	}
}

// blockTableSQL returns the statement that creates the block table bt for
// the key columns cols.
func blockTableSQL(bt string, cols []keyColumn) string {
	var defs, same []string
	for i, c := range cols {
		defs = append(defs, strings.TrimSpace(fmt.Sprintf("s_%d %s %s", i+1, c.typ, c.collate)))
		if i > 0 {
			same = append(same, fmt.Sprintf("(s_1 IS NULL) = (s_%d IS NULL)", i+1))
		}
	}
	if len(same) > 0 {
		defs = append(defs, "CHECK ("+strings.Join(same, " AND ")+")")
	}
	return `CREATE TABLE ` + bt + ` (
			` + strings.Join(defs, ",\n\t\t\t") + `,
			hash bytea,
			dirty boolean NOT NULL DEFAULT false
		) WITH (fillfactor = 80)`
}

// indexSQL returns the statements that create the indexes of the block
// table of schema.table.
func indexSQL(schema, table string, nkey int) []string {
	return blockIndexSQL(blockTableName(schema, table), nkey)
}

// blockIndexSQL returns the statements that create the indexes of the
// block table bt with nkey key columns: a unique one on the start of the
// blocks, in key order, which finds the block of a key; a unique one that
// lets only one block have the open start; and one on the dirty blocks in
// key order. The open start sorts first in the indexes, as in every read
// of a block list: a read in another NULL order cannot use them.
func blockIndexSQL(bt string, nkey int) []string {
	order := keyOrderSQL(nkey, "")
	return []string{
		"CREATE UNIQUE INDEX ON " + bt + " (" + order + ")",
		"CREATE UNIQUE INDEX ON " + bt + " ((s_1 IS NULL)) WHERE s_1 IS NULL",
		"CREATE INDEX ON " + bt + " (" + order + ") WHERE dirty",
	}
}

// blockTableLayout is the comment of a block table. It names the layout of
// the table by a hash of its definition for an example key of two
// columns, so any change of the statements that create a block table gives
// a new layout, and the key of a real table does not change it. A block
// table with another comment has another layout, and blockmap does not use
// it.
var blockTableLayout = func() string {
	cols := []keyColumn{{typ: "integer"}, {typ: "text", collate: `COLLATE "pg_catalog"."C"`}}
	ddl := append([]string{blockTableSQL(`"s"."t"`, cols)}, blockIndexSQL(`"s"."t"`, len(cols))...)
	return layoutMark("block table", strings.Join(ddl, ";\n"))
}()

// markSQL returns the statement that marks dirty the blocks of the keys of
// schema.table. $1... are arrays with the text of each key column, cast
// with castTypes and compared in the collation of the key column, as the
// blocks were cut. A key belongs to the block with the largest start that
// is not after the key; a key before every start belongs to the first
// block, the block with the open start.
//
// The blocks are found by their start, not by the place of their rows: a
// hash update of a block at the same time makes a new version of its row,
// and the mark must still find it. NULL is never equal to NULL, so the join
// on the start cannot find the block with the open start; a second UPDATE
// in the same statement marks it.
func markSQL(schema, table string, castTypes []string, keyCols []keyColumn) string {
	bt := blockTableName(schema, table)
	n := len(castTypes)
	var unnestArgs, cols, keys, eq []string
	for i, t := range castTypes {
		unnestArgs = append(unnestArgs, fmt.Sprintf("$%d::text[]", i+1))
		cols = append(cols, fmt.Sprintf("c_%d", i+1))
		keys = append(keys, strings.TrimSpace(fmt.Sprintf("k.c_%d::%s %s", i+1, t, keyCols[i].collate)))
		eq = append(eq, fmt.Sprintf("b.s_%d = f.s_%d", i+1, i+1))
	}
	return `WITH k AS (
			SELECT * FROM unnest(` + strings.Join(unnestArgs, ", ") + `) AS u(` + strings.Join(cols, ", ") + `)
		), f AS (
			SELECT DISTINCT ` + startListSQL(n, "x", "") + ` FROM k
			LEFT JOIN LATERAL (SELECT ` + startListSQL(n, "b", "") + ` FROM ` + bt + ` b
				WHERE ` + startRowSQL(n, "b") + ` <= (` + strings.Join(keys, ", ") + `)
				ORDER BY ` + startListSQL(n, "b", " DESC NULLS LAST") + ` LIMIT 1) x ON true
		), first AS (
			UPDATE ` + bt + ` b SET dirty = true
			WHERE b.s_1 IS NULL AND EXISTS (SELECT 1 FROM f WHERE f.s_1 IS NULL)
		)
		UPDATE ` + bt + ` b SET dirty = true FROM f WHERE ` + strings.Join(eq, " AND ")
}

// markAllSQL returns the statement that marks every block of schema.table
// dirty.
func markAllSQL(schema, table string) string {
	return `UPDATE ` + blockTableName(schema, table) + ` SET dirty = true`
}

// setSnapshotSQL returns the statement that gives the current transaction
// the exported snapshot name. The name comes from the server.
func setSnapshotSQL(name string) string {
	return "SET TRANSACTION SNAPSHOT '" + strings.ReplaceAll(name, "'", "''") + "'"
}

// addTableSQL returns the statement that puts schema.table in the
// publication pub.
func addTableSQL(pub, schema, table string) string {
	return "ALTER PUBLICATION " + pgx.Identifier{pub}.Sanitize() + " ADD TABLE " + pgx.Identifier{schema, table}.Sanitize()
}

// lockMetadataSQL returns the query that locks the metadata row of the
// table $1.$2 and gives its generation.
func lockMetadataSQL() string {
	return `SELECT generation FROM ` + metadataTableName() + ` WHERE schema_name = $1 AND table_name = $2 FOR UPDATE`
}

// setGenerationSQL returns the statement that writes the generation $3 and
// the previous generation $4 of the block list of the table $1.$2.
func setGenerationSQL() string {
	return `UPDATE ` + metadataTableName() + ` SET generation = $3, prev_generation = $4
		WHERE schema_name = $1 AND table_name = $2`
}

// insertStartsSQL returns the statement that adds dirty blocks without a
// hash to the block table of the table. $1... are one text array per start
// column.
func insertStartsSQL(info *tableInfo) string {
	n := len(info.key)
	var unnest, alias, sel []string
	for k := 0; k < n; k++ {
		unnest = append(unnest, fmt.Sprintf("$%d::text[]", k+1))
		alias = append(alias, fmt.Sprintf("s_%d", k+1))
		sel = append(sel, fmt.Sprintf("u.s_%d::%s", k+1, info.keyCols[k].typ))
	}
	return `INSERT INTO ` + blockTableName(info.schema, info.table) + ` (` + startListSQL(n, "", "") + `, hash, dirty)
		SELECT ` + joinComma(sel) + `, NULL, true FROM unnest(` + joinComma(unnest) + `) AS u(` + joinComma(alias) + `)`
}

// countBlocksSQL returns the query of the number of blocks of the table.
func countBlocksSQL(info *tableInfo) string {
	return `SELECT count(*) FROM ` + blockTableName(info.schema, info.table)
}

// clearBlockSQL returns the statement that marks the block of the table
// that starts at start dirty and removes its hash, and its parameters.
func clearBlockSQL(info *tableInfo, start []string) (string, []any) {
	cond, args := blockCondSQL(info, "b", start, 1)
	return `UPDATE ` + blockTableName(info.schema, info.table) + ` b SET dirty = true, hash = NULL WHERE ` + cond, args
}

// deleteBlockSQL returns the statement that removes the block of the table
// that starts at start, and its parameters.
func deleteBlockSQL(info *tableInfo, start []string) (string, []any) {
	cond, args := blockCondSQL(info, "b", start, 1)
	return `DELETE FROM ` + blockTableName(info.schema, info.table) + ` b WHERE ` + cond, args
}
