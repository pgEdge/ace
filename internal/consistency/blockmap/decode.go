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
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/pkg/logger"
)

// isNoSlotErr reports whether err means that the replication slot does not
// exist, for example after a forced blockmap teardown.
func isNoSlotErr(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "42704"
}

// Since we're using the native pgoutput plugin, there are some wire protocol
// specifics that need to be used for parsing the messages. pglogrepl helps
// abstract away a lot of the low-level details, but wherever raw codes, flags, OIDs,
// etc. are used, we have provided the necessary context when needed.

// cdcMsg is one decoded change (INSERT, UPDATE or DELETE) with what the
// block list needs to mark the block of the change dirty.
type cdcMsg struct {
	operation string
	schema    string
	table     string
	// pkey is the primary key of the table at the time of the change.
	pkey *tableKey
	// key holds the text of each primary key column of the changed row, as
	// pgoutput sends it, in the order of the primary key. Only the key is
	// kept: the block is hashed again from the table.
	key []string
	// relid is the oid of the table of the change.
	relid uint32
}

// tableKey is the primary key of a published table and the way to take it
// from a change.
type tableKey struct {
	// pos is the position of each primary key column, in the order of the
	// primary key, among the columns of the relation message.
	pos []int
	// castTypes is the cast type of each primary key column, in the order of
	// the primary key.
	castTypes []string
}

// getDrainTargetLSN returns the snapshot position a bounded drain must reach
// before it is considered caught up. Two requirements shape it:
//
//   - It must cover every commit visible to readers at call time. The flush
//     LSN alone does not: transactions applied by Spock commit asynchronously
//     (synchronous_commit=off), so a row can be visible while its commit
//     record is still ahead of the flush pointer, and a flush-LSN target
//     would let the drain stop before covering it.
//   - It must be reachable by the walsender, whose send pointer is capped by
//     *flushed* WAL. The raw insert LSN is not always reachable: the WAL
//     writer flushes partial pages only up to the last async commit, so an
//     insert-LSN target behind a non-commit tail record could stall the
//     drain until the next checkpoint.
//
// Both are satisfied by nudging a trivial committing transaction and reading
// the insert LSN in the same statement: every previously visible commit sits
// at or below the captured position, and the nudge's own commit record lands
// just above it, guaranteeing the WAL writer flushes past the target within
// one wal_writer_delay in every synchronous_commit configuration.
func getDrainTargetLSN(ctx context.Context, pool *pgxpool.Pool) (pglogrepl.LSN, error) {
	var lsnStr string
	var xid int64
	err := pool.QueryRow(ctx, "SELECT pg_current_wal_insert_lsn(), txid_current()").Scan(&lsnStr, &xid)
	if err != nil {
		return 0, fmt.Errorf("failed to fetch drain target LSN: %w", err)
	}
	if lsnStr == "" {
		return 0, fmt.Errorf("pg_current_wal_insert_lsn returned empty string")
	}
	lsn, err := pglogrepl.ParseLSN(lsnStr)
	if err != nil {
		return 0, fmt.Errorf("failed to parse drain target LSN %s: %w", lsnStr, err)
	}
	return lsn, nil
}

// loadTableKey reads the primary key of the table of rel and the cast types
// of its columns from the catalog, and finds the key columns among the
// columns of rel.
//
// The table is found by the oid of rel, so a table renamed after the
// change is still found. If no table has the oid now, the result is a nil
// key and no error: the table was dropped after the change.
//
// The replica identity of the table must have the columns of the primary key
// and no others: REPLICA IDENTITY DEFAULT, or USING INDEX on an index with
// the same columns. A DELETE sends only the replica identity columns, so
// without a key column the block of the row cannot be found. Other replica
// identities, such as FULL, are not supported. FULL is checked by its mode:
// with FULL every column is an identity column, so on a table that has only
// key columns the check of the columns passes.
func loadTableKey(ctx context.Context, db queries.DBQuerier, rel *pglogrepl.RelationMessage) (*tableKey, error) {
	var schema, table string
	err := db.QueryRow(ctx, tableNameSQL, rel.RelationID).Scan(&schema, &table)
	if errors.Is(err, pgx.ErrNoRows) {
		logger.Warn("table %s.%s was dropped; its changes in the slot are skipped", rel.Namespace, rel.RelationName)
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("table of %s.%s: %w", rel.Namespace, rel.RelationName, err)
	}
	pk, err := queries.GetPrimaryKey(ctx, db, schema, table)
	if err != nil {
		return nil, fmt.Errorf("primary key of %s.%s: %w", rel.Namespace, rel.RelationName, err)
	}
	if len(pk) == 0 {
		return nil, fmt.Errorf("%s.%s has no primary key", rel.Namespace, rel.RelationName)
	}
	castTypes, err := queries.GetCastTypes(ctx, db, schema, table)
	if err != nil {
		return nil, fmt.Errorf("cast types of %s.%s: %w", rel.Namespace, rel.RelationName, err)
	}
	return matchTableKey(rel, pk, castTypes)
}

// matchTableKey finds the primary key columns pk among the columns of rel by
// name. pk and castTypes come from the catalog now; castTypes has the cast
// type of every column.
//
// The identity columns of rel must be exactly the columns of pk, or the
// result is an error. rel describes the table at the commit of the change,
// so the check also fails when the names of the key columns changed after
// that commit.
//
// A change of the primary key columns that keeps their names and types,
// such as a key column dropped and added again, is not seen here.
func matchTableKey(rel *pglogrepl.RelationMessage, pk []string, castTypes map[string]string) (*tableKey, error) {
	if rel.ReplicaIdentity == 'f' {
		return nil, fmt.Errorf("the replica identity of %s.%s is FULL, which is not supported; "+
			"use REPLICA IDENTITY DEFAULT, or USING INDEX on an index with exactly the columns of the primary key",
			rel.Namespace, rel.RelationName)
	}
	var identity []string
	for _, col := range rel.Columns {
		if col.Flags&1 != 0 {
			identity = append(identity, col.Name)
		}
	}
	if !sameColumns(identity, pk) {
		return nil, fmt.Errorf("the replica identity of %s.%s has the columns (%s) in the change, but its primary key has the columns (%s); "+
			"use REPLICA IDENTITY DEFAULT, or USING INDEX on an index with exactly the columns of the primary key; "+
			"after a change of the primary key columns, run blockmap build for the table again",
			rel.Namespace, rel.RelationName, strings.Join(identity, ", "), strings.Join(pk, ", "))
	}

	k := &tableKey{pos: make([]int, len(pk)), castTypes: make([]string, len(pk))}
	for i, name := range pk {
		typ := castTypes[name]
		if typ == "" {
			return nil, fmt.Errorf("no cast type for the primary key column %s of %s.%s", name, rel.Namespace, rel.RelationName)
		}
		k.pos[i] = slices.IndexFunc(rel.Columns, func(c *pglogrepl.RelationMessageColumn) bool { return c.Name == name })
		k.castTypes[i] = typ
	}
	return k, nil
}

// sameColumns reports whether a and b have the same column names, in any
// order. The names of the columns of a table are unique.
func sameColumns(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for _, name := range a {
		if !slices.Contains(b, name) {
			return false
		}
	}
	return true
}

// errUnchangedKey means that a key column of a row came as an unchanged
// value stored out of line, with no text.
var errUnchangedKey = errors.New("unchanged TOAST value")

// keyOfChange returns the text of each primary key column of the row of a
// change, in the order of the primary key. A key column must come in the
// text format: a NULL, an unchanged TOAST value or a binary value is an
// error, because the block of the row cannot be found for it.
func keyOfChange(rel *pglogrepl.RelationMessage, pkey *tableKey, tup *pglogrepl.TupleData) ([]string, error) {
	if tup == nil {
		return nil, fmt.Errorf("the change has no row")
	}
	key := make([]string, len(pkey.pos))
	for i, j := range pkey.pos {
		if j >= len(tup.Columns) {
			return nil, fmt.Errorf("the row has %d columns, the relation has %d", len(tup.Columns), len(rel.Columns))
		}
		col := tup.Columns[j]
		name := rel.Columns[j].Name
		switch col.DataType {
		case pglogrepl.TupleDataTypeText:
			key[i] = string(col.Data)
		case pglogrepl.TupleDataTypeNull:
			return nil, fmt.Errorf("the primary key column %s is NULL", name)
		case pglogrepl.TupleDataTypeToast:
			return nil, fmt.Errorf("the primary key column %s: %w", name, errUnchangedKey)
		default:
			return nil, fmt.Errorf("the primary key column %s has the data type %q, not text", name, col.DataType)
		}
	}
	return key, nil
}
