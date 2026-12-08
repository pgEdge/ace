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
// mark it, close it to PUBLIC and create its CDC metadata table.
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
