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
	"errors"
	"fmt"
	"text/template"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// MtreeAppNamePrefix starts the application_name of every session of an
// mtree command, so that another command can find these sessions in
// pg_stat_activity.
const MtreeAppNamePrefix = "ace mtree "

var mtreeSessionTemplates = struct {
	ListMtreeSessions  *template.Template
	SetApplicationName *template.Template
	TableOID           *template.Template
	TableOIDs          *template.Template
	TreeTableOIDs      *template.Template
}{
	// application_name is visible for the sessions of all roles; the
	// client address and the start time only for the sessions that the
	// role may see in full.
	ListMtreeSessions: template.Must(template.New("listMtreeSessions").Parse(`
		SELECT a.pid, a.application_name, pg_catalog.host(a.client_addr), a.backend_start
		FROM pg_catalog.pg_stat_activity a
		WHERE a.datname = pg_catalog.current_database()
			AND pg_catalog.starts_with(a.application_name, $1)
		ORDER BY a.pid`)),
	SetApplicationName: template.Must(template.New("setApplicationName").Parse(`
		SELECT pg_catalog.set_config('application_name', $1, false)`)),
	TableOID: template.Must(template.New("tableOID").Parse(`
		SELECT pg_catalog.to_regclass($1)::pg_catalog.oid`)),
	TableOIDs: template.Must(template.New("tableOIDs").Parse(`
		SELECT r.oid, t.name
		FROM pg_catalog.unnest($1::text[]) AS t(name),
			LATERAL (SELECT pg_catalog.to_regclass(t.name)::pg_catalog.oid AS oid) r
		WHERE r.oid IS NOT NULL`)),
	TreeTableOIDs: template.Must(template.New("treeTableOIDs").Funcs(aceTemplateFuncs).Parse(`
		SELECT r.oid, m.schema_name || '.' || m.table_name
		FROM {{aceSchema}}.ace_mtree_metadata m,
			LATERAL (SELECT pg_catalog.to_regclass(pg_catalog.quote_ident(m.schema_name) || '.' ||
				pg_catalog.quote_ident(m.table_name))::pg_catalog.oid AS oid) r
		WHERE r.oid IS NOT NULL`)),
}

// MtreeSession is a session of an mtree command that pg_stat_activity
// shows. ClientAddr and BackendStart are empty when the role of ACE may not
// see them.
type MtreeSession struct {
	PID          int
	AppName      string
	ClientAddr   string
	BackendStart time.Time
}

// ListMtreeSessions returns the sessions in the database of db whose
// application_name marks an mtree command, the session of db too.
func ListMtreeSessions(ctx context.Context, db DBQuerier) ([]MtreeSession, error) {
	sql, err := RenderSQL(mtreeSessionTemplates.ListMtreeSessions, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to render ListMtreeSessions SQL: %w", err)
	}
	rows, err := db.Query(ctx, sql, MtreeAppNamePrefix)
	if err != nil {
		return nil, fmt.Errorf("query to list the sessions of mtree commands failed: %w", err)
	}
	defer rows.Close()
	var out []MtreeSession
	for rows.Next() {
		var (
			s     MtreeSession
			addr  *string
			start *time.Time
		)
		if err := rows.Scan(&s.PID, &s.AppName, &addr, &start); err != nil {
			return nil, fmt.Errorf("failed to read the sessions of mtree commands: %w", err)
		}
		if addr != nil {
			s.ClientAddr = *addr
		}
		if start != nil {
			s.BackendStart = *start
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("query to list the sessions of mtree commands failed: %w", err)
	}
	return out, nil
}

// SetApplicationName sets the application_name of the session of db.
func SetApplicationName(ctx context.Context, db DBQuerier, name string) error {
	sql, err := RenderSQL(mtreeSessionTemplates.SetApplicationName, nil)
	if err != nil {
		return fmt.Errorf("failed to render SetApplicationName SQL: %w", err)
	}
	if _, err := db.Exec(ctx, sql, name); err != nil {
		return fmt.Errorf("query to set application_name failed: %w", err)
	}
	return nil
}

// TableOID returns the OID of schema.table, and false if the table does not
// exist.
func TableOID(ctx context.Context, db DBQuerier, schema, table string) (uint32, bool, error) {
	sql, err := RenderSQL(mtreeSessionTemplates.TableOID, nil)
	if err != nil {
		return 0, false, fmt.Errorf("failed to render TableOID SQL: %w", err)
	}
	var oid *uint32
	name := pgx.Identifier{schema, table}.Sanitize()
	if err := db.QueryRow(ctx, sql, name).Scan(&oid); err != nil {
		return 0, false, fmt.Errorf("query to find table %s failed: %w", name, err)
	}
	if oid == nil {
		return 0, false, nil
	}
	return *oid, true, nil
}

// TableOIDs returns the OIDs of the tables named by the [schema, table]
// pairs, with the qualified name of each. A table that does not exist is
// left out.
func TableOIDs(ctx context.Context, db DBQuerier, tables [][2]string) (map[uint32]string, error) {
	out := make(map[uint32]string, len(tables))
	if len(tables) == 0 {
		return out, nil
	}
	sql, err := RenderSQL(mtreeSessionTemplates.TableOIDs, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to render TableOIDs SQL: %w", err)
	}
	names := make([]string, len(tables))
	plain := make(map[string]string, len(tables))
	for i, t := range tables {
		names[i] = pgx.Identifier{t[0], t[1]}.Sanitize()
		plain[names[i]] = t[0] + "." + t[1]
	}
	rows, err := db.Query(ctx, sql, names)
	if err != nil {
		return nil, fmt.Errorf("query to find the tables failed: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			oid  uint32
			name string
		)
		if err := rows.Scan(&oid, &name); err != nil {
			return nil, fmt.Errorf("failed to read the tables: %w", err)
		}
		out[oid] = plain[name]
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("query to find the tables failed: %w", err)
	}
	return out, nil
}

// TreeTableOIDs returns the tables that have a row in the metadata table
// of the Merkle trees, by OID, with the qualified name of each. It returns
// nothing if the metadata table or the schema of ACE does not exist.
func TreeTableOIDs(ctx context.Context, db DBQuerier) (map[uint32]string, error) {
	sql, err := RenderSQL(mtreeSessionTemplates.TreeTableOIDs, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to render TreeTableOIDs SQL: %w", err)
	}
	out := make(map[uint32]string)
	rows, err := db.Query(ctx, sql)
	if err != nil {
		if isMissingRelation(err) {
			return out, nil
		}
		return nil, fmt.Errorf("query to list the tables with a Merkle tree failed: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			oid  uint32
			name string
		)
		if err := rows.Scan(&oid, &name); err != nil {
			return nil, fmt.Errorf("failed to read the tables with a Merkle tree: %w", err)
		}
		out[oid] = name
	}
	if err := rows.Err(); err != nil {
		if isMissingRelation(err) {
			return map[uint32]string{}, nil
		}
		return nil, fmt.Errorf("query to list the tables with a Merkle tree failed: %w", err)
	}
	return out, nil
}

// isMissingRelation reports whether err is SQLSTATE 42P01 (undefined_table)
// or 3F000 (invalid_schema_name).
func isMissingRelation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && (pgErr.Code == "42P01" || pgErr.Code == "3F000")
}
