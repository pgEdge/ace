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

	"github.com/jackc/pgx/v5"
)

// spoolMarkTableName is the name of the table of spool marks. The table
// keeps a row for each spool file that a listener of a slot writes on the
// ACE host: the tree, and the generation that the header and the name of
// the file also have. The row is written in the apply transaction before
// the file, and again in each apply transaction that adds to the file. It
// is removed in the transaction that applies the file to the tree. So a
// mark without the file of its generation shows changes that the slot has
// confirmed and that no file in the spool that reads it has, and a file
// without a mark was applied already.
const spoolMarkTableName = "ace_cdc_spool"

// spoolMarkTable returns the quoted name of the table of spool marks in
// schema.
func spoolMarkTable(schema string) string {
	return pgx.Identifier{schema, spoolMarkTableName}.Sanitize()
}

// SpoolMark is the mark of a spool file of a slot: the quoted name and the
// OID of the tree table, the generation of the file, and the directory and
// the host of the file.
type SpoolMark struct {
	Tree string
	OID  uint32
	Gen  []byte
	Dir  string
	Host string
}

// CreateSpoolMarkTable creates the table of spool marks in schema.
func CreateSpoolMarkTable(ctx context.Context, db DBQuerier, schema string) error {
	sql := fmt.Sprintf(`CREATE TABLE %s (
		slot_name text NOT NULL,
		tree_name text NOT NULL,
		gen bytea NOT NULL,
		tree_oid oid NOT NULL,
		spool_dir text NOT NULL,
		host text NOT NULL,
		PRIMARY KEY (slot_name, tree_name, gen))`, spoolMarkTable(schema))
	if _, err := db.Exec(ctx, sql); err != nil { // nosemgrep
		return fmt.Errorf("failed to create the table of spool marks: %w", err)
	}
	return nil
}

// SpoolMarkTableExists reports whether schema has the table of spool marks.
func SpoolMarkTableExists(ctx context.Context, db DBQuerier, schema string) (bool, error) {
	var exists bool
	if err := db.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, spoolMarkTable(schema)).Scan(&exists); err != nil {
		return false, fmt.Errorf("failed to look up the table of spool marks: %w", err)
	}
	return exists, nil
}

// AddSpoolMarksSQL returns the statement that adds a mark for the slot $1
// for each of the trees $2, with the OIDs $3 and the generations $4, and
// with the directory $5 and the host $6. A mark that exists stays as it is.
func AddSpoolMarksSQL(schema string) string {
	return fmt.Sprintf(`INSERT INTO %s (slot_name, tree_name, gen, tree_oid, spool_dir, host)
		SELECT $1, u.t, u.g, u.o, $5, $6 FROM unnest($2::text[], $3::oid[], $4::bytea[]) AS u(t, o, g)
		ON CONFLICT (slot_name, tree_name, gen) DO NOTHING`,
		spoolMarkTable(schema))
}

// DeleteSpoolMark removes the mark of the generation gen of tree for slot.
func DeleteSpoolMark(ctx context.Context, db DBQuerier, schema, slot, tree string, gen []byte) error {
	sql := fmt.Sprintf(`DELETE FROM %s WHERE slot_name = $1 AND tree_name = $2 AND gen = $3`, spoolMarkTable(schema))
	if _, err := db.Exec(ctx, sql, slot, tree, gen); err != nil { // nosemgrep
		return fmt.Errorf("failed to remove the spool mark of %s: %w", tree, err)
	}
	return nil
}

// GetSpoolMarks returns the marks of slot, in the order of the tree names.
func GetSpoolMarks(ctx context.Context, db DBQuerier, schema, slot string) ([]SpoolMark, error) {
	sql := fmt.Sprintf(`SELECT tree_name, tree_oid, gen, spool_dir, host FROM %s WHERE slot_name = $1 ORDER BY tree_name, gen`, spoolMarkTable(schema))
	rows, err := db.Query(ctx, sql, slot) // nosemgrep
	if err != nil {
		return nil, fmt.Errorf("failed to read the spool marks of slot %s: %w", slot, err)
	}
	defer rows.Close()
	var marks []SpoolMark
	for rows.Next() {
		var m SpoolMark
		if err := rows.Scan(&m.Tree, &m.OID, &m.Gen, &m.Dir, &m.Host); err != nil {
			return nil, fmt.Errorf("failed to read the spool marks of slot %s: %w", slot, err)
		}
		marks = append(marks, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read the spool marks of slot %s: %w", slot, err)
	}
	return marks, nil
}
