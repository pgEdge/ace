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
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// MtreeLeafIndexDDL returns the command that creates the leaf index of the
// tree table mtreeTable, a quoted name.
func MtreeLeafIndexDDL(mtreeTable string) (string, error) {
	sql, err := RenderSQL(SQLTemplates.CreateMtreeLeafIndex, map[string]any{"MtreeTable": mtreeTable})
	if err != nil {
		return "", fmt.Errorf("failed to render CreateMtreeLeafIndex SQL: %w", err)
	}
	return strings.TrimSpace(sql), nil
}

// CreateMtreeLeafIndex creates the leaf index of the tree table mtreeTable.
// A range_start too large for an index entry gives an error that wraps
// ErrNoLeafIndex. Such a bound is valid for the tree, only not for its
// index.
func CreateMtreeLeafIndex(ctx context.Context, db DBQuerier, mtreeTable string) error {
	sql, err := MtreeLeafIndexDDL(mtreeTable)
	if err != nil {
		return err
	}
	if _, err := db.Exec(ctx, sql); err != nil {
		if IsIndexEntryTooLarge(err) {
			return fmt.Errorf("%w: a bound of '%s' is too large for the leaf index: %w", ErrNoLeafIndex, mtreeTable, err)
		}
		return fmt.Errorf("query to create the leaf index of '%s' failed: %w", mtreeTable, err)
	}
	return nil
}

// ErrNoLeafIndex means that a tree gets no leaf index because a bound does
// not fit in an index entry. CDC then finds the leaf of a key by a scan of
// the leaves.
var ErrNoLeafIndex = errors.New("a leaf bound is too large for the leaf index")

// IsIndexEntryTooLarge reports whether err is the error of a value that does
// not fit in an index entry.
func IsIndexEntryTooLarge(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "54000"
}

// DropMtreeLeafIndex drops the leaf index of the tree table mtreeTable, a
// quoted name, and reports whether the table had one. The leaf index is the
// only index of a tree table besides its primary key.
func DropMtreeLeafIndex(ctx context.Context, db DBQuerier, mtreeTable string) (bool, error) {
	sql, err := RenderSQL(SQLTemplates.ListMtreeLeafIndexes, nil)
	if err != nil {
		return false, fmt.Errorf("failed to render ListMtreeLeafIndexes SQL: %w", err)
	}
	rows, err := db.Query(ctx, sql, mtreeTable)
	if err != nil {
		return false, fmt.Errorf("query to find the leaf index of '%s' failed: %w", mtreeTable, err)
	}
	names, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (string, error) {
		var schema, name string
		err := row.Scan(&schema, &name)
		return pgx.Identifier{schema, name}.Sanitize(), err
	})
	if err != nil {
		return false, fmt.Errorf("query to find the leaf index of '%s' failed: %w", mtreeTable, err)
	}
	for _, name := range names {
		sql, err := RenderSQL(SQLTemplates.DropMtreeLeafIndex, map[string]any{"Index": name})
		if err != nil {
			return false, fmt.Errorf("failed to render DropMtreeLeafIndex SQL: %w", err)
		}
		// The name comes from the catalog and is quoted.
		if _, err := db.Exec(ctx, sql); err != nil { // nosemgrep
			return false, fmt.Errorf("query to drop the leaf index %s failed: %w", name, err)
		}
	}
	return len(names) > 0, nil
}
