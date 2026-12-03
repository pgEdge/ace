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

	"github.com/jackc/pgx/v5"
)

// FindLeafOutOfOrder returns the position of the first leaf of the tree
// table mtreeTable that breaks the order of the leaves. found is false
// when the leaves cover the key space once, without gaps and overlaps.
func FindLeafOutOfOrder(ctx context.Context, db DBQuerier, mtreeTable string) (pos int64, found bool, err error) {
	sql, err := RenderSQL(SQLTemplates.FindLeafOutOfOrder, map[string]any{"MtreeTable": mtreeTable})
	if err != nil {
		return 0, false, fmt.Errorf("failed to render FindLeafOutOfOrder SQL: %w", err)
	}
	err = db.QueryRow(ctx, sql).Scan(&pos) // nosemgrep
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("query to check the leaf ranges of '%s' failed: %w", mtreeTable, err)
	}
	return pos, true, nil
}
