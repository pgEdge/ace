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
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/pgedge/ace/pkg/config"
)

// The functions of this file build the SQL text of blockmap. Every name in
// the text is quoted with pgx.Identifier, and every value is a bound
// parameter. The only literal is the comment of the schema, a constant
// without quote characters.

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
		`CREATE TABLE ` + sch + `.` + metadataTable + ` (
			schema_name text NOT NULL,
			table_name text NOT NULL,
			generation timestamptz NOT NULL,
			key text[] NOT NULL,
			num_blocks bigint NOT NULL,
			block_table text NOT NULL,
			hash_version int NOT NULL,
			hash_basis text NOT NULL,
			shape jsonb NOT NULL,
			PRIMARY KEY (schema_name, table_name)
		)`,
	}
}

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
// built table: $1 schema, $2 table, $3 generation, $4 key, $5 number of
// blocks, $6 block table, $7 hash version, $8 hash basis, $9 shape of the
// table on the node.
func upsertMetadataSQL() string {
	return `INSERT INTO ` + metadataTableName() + `
		(schema_name, table_name, generation, key, num_blocks,
			block_table, hash_version, hash_basis, shape)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT (schema_name, table_name) DO UPDATE SET
			generation = EXCLUDED.generation, key = EXCLUDED.key,
			block_table = EXCLUDED.block_table, hash_version = EXCLUDED.hash_version,
			hash_basis = EXCLUDED.hash_basis, shape = EXCLUDED.shape,
			num_blocks = EXCLUDED.num_blocks`
}

// insertBlocksSQL returns the statement that adds blocks to the block table
// of the table. $1 is an array of block ids, then come one text array per
// start column, one per end column, and an array of hashes.
func insertBlocksSQL(info *tableInfo) string {
	n := len(info.key)
	unnest := []string{"$1::bigint[]"}
	alias := []string{"id"}
	var sel []string
	for i, side := range []string{"s", "e"} {
		for k := 0; k < n; k++ {
			unnest = append(unnest, fmt.Sprintf("$%d::text[]", 2+i*n+k))
			alias = append(alias, fmt.Sprintf("%s_%d", side, k+1))
			sel = append(sel, fmt.Sprintf("u.%s_%d::%s", side, k+1, info.keyCols[k].typ))
		}
	}
	unnest = append(unnest, fmt.Sprintf("$%d::bytea[]", 2+2*n))
	alias = append(alias, "h")
	return `INSERT INTO ` + blockTableName(info.schema, info.table) + ` (block_id, ` +
		startCols(n, "") + `, ` + endCols(n) + `, hash)
		SELECT u.id, ` + joinComma(sel) + `, u.h FROM unnest(` + joinComma(unnest) + `) AS u(` + joinComma(alias) + `)`
}

// boundColumnsSQL returns "s_1::text, ..., e_1::text, ..." for n key
// columns: the start and the end of a block as text.
func boundColumnsSQL(n int) string {
	var texts []string
	for _, side := range []string{"s", "e"} {
		for i := 1; i <= n; i++ {
			texts = append(texts, fmt.Sprintf("%s_%d::text", side, i))
		}
	}
	return strings.Join(texts, ", ")
}

// dirtyBlockIDsSQL returns the query of the dirty blocks of the table after
// block $1, at most $2 of them, or all for a NULL $2, in block order.
func dirtyBlockIDsSQL(info *tableInfo) string {
	return `SELECT block_id FROM ` + blockTableName(info.schema, info.table) +
		` WHERE dirty AND block_id > $1 ORDER BY block_id LIMIT $2`
}

// lockDirtyBlockSQL returns the query that locks block $1 of the table if it
// is dirty and no other session holds it, and gives its bounds as text.
func lockDirtyBlockSQL(info *tableInfo) string {
	return `SELECT ` + boundColumnsSQL(len(info.key)) + ` FROM ` + blockTableName(info.schema, info.table) +
		` WHERE block_id = $1 AND dirty FOR UPDATE SKIP LOCKED`
}

// storeHashSQL returns the statement that stores the hash $2 of block $1
// and clears its dirty flag.
func storeHashSQL(info *tableInfo) string {
	return `UPDATE ` + blockTableName(info.schema, info.table) + ` SET hash = $2, dirty = false WHERE block_id = $1`
}

// dirtyShareSQL returns the query of the number of dirty blocks and of all
// blocks of the table $1.$2.
func dirtyShareSQL(info *tableInfo) string {
	return `SELECT (SELECT count(*) FROM ` + blockTableName(info.schema, info.table) + ` WHERE dirty),
			(SELECT num_blocks FROM ` + metadataTableName() + ` WHERE schema_name = $1 AND table_name = $2)`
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
// the shape of the table $1.$2 that its block list was built for.
func listStateSQL() string {
	return `SELECT hash_version, hash_basis, shape FROM ` + metadataTableName() + `
		WHERE schema_name = $1 AND table_name = $2`
}

// blockListsSQL returns the query of one text that names every block list
// and its generation. The generation is written in UTC, so two reads of
// the text can be compared whatever the time zone of their sessions.
func blockListsSQL() string {
	return `SELECT coalesce(string_agg(format('%I.%I %s', schema_name, table_name,
			to_char(generation AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US')),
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

// blockHashesSQL returns the query of the hashes and the dirty flags of the
// blocks of the table, in block order.
func blockHashesSQL(info *tableInfo) string {
	return `SELECT block_id, hash, dirty FROM ` + blockTableName(info.schema, info.table) + ` ORDER BY block_id`
}

// blockBoundsSQL returns the query of the bounds, as text, of the blocks
// $1 of the table, in block order.
func blockBoundsSQL(info *tableInfo) string {
	return `SELECT ` + boundColumnsSQL(len(info.key)) + ` FROM ` +
		blockTableName(info.schema, info.table) + ` WHERE block_id = ANY ($1) ORDER BY block_id`
}

// createObjectsSQL returns the statements that create the block table of
// schema.table again. The block table has one row per block: its number in
// key order, the start and the end of its key range in typed columns with
// the collation of the key, its hash, and whether it changed after the
// hash. The first block has no start and the last block has no end.
func createObjectsSQL(schema, table string, cols []keyColumn) []string {
	bt := blockTableName(schema, table)
	var defs []string
	for i, c := range cols {
		defs = append(defs, fmt.Sprintf("s_%d %s %s", i+1, c.typ, c.collate))
	}
	for i, c := range cols {
		defs = append(defs, fmt.Sprintf("e_%d %s %s", i+1, c.typ, c.collate))
	}
	return []string{
		"DROP TABLE IF EXISTS " + bt,
		`CREATE TABLE ` + bt + ` (
			block_id bigint PRIMARY KEY,
			` + strings.Join(defs, ",\n\t\t\t") + `,
			hash bytea,
			dirty boolean NOT NULL DEFAULT false
		) WITH (fillfactor = 80)`,
	}
}

// indexSQL returns the statements that create the indexes of the block
// table: one on the start of the blocks, which finds the block of a key, and
// one on the dirty blocks.
func indexSQL(schema, table string, nkey int) []string {
	bt := blockTableName(schema, table)
	return []string{
		"CREATE INDEX ON " + bt + " (" + startCols(nkey, "") + ")",
		"CREATE INDEX ON " + bt + " (block_id) WHERE dirty",
	}
}

// markSQL returns the statement that marks dirty the blocks of the keys of
// schema.table. $1... are arrays with the text of each key column, cast
// with castTypes and compared in the collation of the key column, as the
// blocks were cut. A key belongs to the block with the largest start that
// is not after the key; a key before every start belongs to the first
// block.
func markSQL(schema, table string, castTypes []string, keyCols []keyColumn) string {
	bt := blockTableName(schema, table)
	n := len(castTypes)
	var unnestArgs, cols, keys []string
	for i, t := range castTypes {
		unnestArgs = append(unnestArgs, fmt.Sprintf("$%d::text[]", i+1))
		cols = append(cols, fmt.Sprintf("c_%d", i+1))
		keys = append(keys, fmt.Sprintf("k.c_%d::%s %s", i+1, t, keyCols[i].collate))
	}
	order := make([]string, n)
	for i := range order {
		order[i] = fmt.Sprintf("b.s_%d DESC", i+1)
	}
	return `WITH k AS (
			SELECT * FROM unnest(` + strings.Join(unnestArgs, ", ") + `) AS u(` + strings.Join(cols, ", ") + `)
		), f AS (
			SELECT DISTINCT COALESCE((SELECT b.block_id FROM ` + bt + ` b
					WHERE (` + startCols(n, "") + `) <= (` + strings.Join(keys, ", ") + `)
					ORDER BY ` + strings.Join(order, ", ") + ` LIMIT 1), 0) AS block_id
			FROM k
		)
		UPDATE ` + bt + ` b SET dirty = true FROM f WHERE b.block_id = f.block_id`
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
