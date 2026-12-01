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

// KeyBoundTypes returns, for each key column in key order, the type of the
// columns that store the leaf bounds of a Merkle tree: the cast type of the
// key column, with the collation of the key column if it has one.
//
// The leaves are cut in the order of the primary key index, which is the
// order of the collation of the key column. A bound column without this
// collation takes the default collation of the database, and every query
// that compares a key with a bound and has no column of the table in the
// comparison then uses another order than the leaves. With the collation on
// the bound column such a comparison takes the order of the key column, and
// an index on the bound columns has the same order.
//
// castTypes maps a column of the table to its cast type, collations maps a
// column to the quoted, schema-qualified name of its collation. A key column
// of a type without collations is not in collations, and its bound type has
// no COLLATE.
func KeyBoundTypes(key []string, castTypes, collations map[string]string) ([]string, error) {
	types := make([]string, len(key))
	for i, col := range key {
		typ, ok := castTypes[col]
		if !ok {
			return nil, fmt.Errorf("no cast type for key column %q", col)
		}
		if coll, ok := collations[col]; ok {
			typ += " COLLATE " + coll
		}
		types[i] = typ
	}
	return types, nil
}

// BoundType is a column of a relation with its type and collation in the
// form of a bound type.
type BoundType struct {
	Column string
	Type   string
}

// GetBoundTypes returns the columns of relation in their order, each with its
// type and collation in the form of a bound type that a build creates, so
// that the two texts are equal when the column has this bound type. relation
// is a quoted, schema-qualified name: the tree table or the key type of a
// composite key. A relation that does not exist gives no columns.
func GetBoundTypes(ctx context.Context, db DBQuerier, relation string) ([]BoundType, error) {
	sql, err := RenderSQL(SQLTemplates.GetBoundTypes, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to render GetBoundTypes SQL: %w", err)
	}
	rows, err := db.Query(ctx, sql, relation)
	if err != nil {
		return nil, fmt.Errorf("query to get bound types of %s failed: %w", relation, err)
	}
	defer rows.Close()

	var types []BoundType
	for rows.Next() {
		var b BoundType
		if err := rows.Scan(&b.Column, &b.Type); err != nil {
			return nil, fmt.Errorf("failed to scan bound type: %w", err)
		}
		types = append(types, b)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over bound types: %w", err)
	}
	return types, nil
}

// GetTypeText returns the text in which a column of type typ reads back as a
// bound type. typ is a quoted, schema-qualified name of a type outside
// pg_catalog, such as the key type of a composite key. A type that does not
// exist gives an empty string.
func GetTypeText(ctx context.Context, db DBQuerier, typ string) (string, error) {
	sql, err := RenderSQL(SQLTemplates.GetTypeText, nil)
	if err != nil {
		return "", fmt.Errorf("failed to render GetTypeText SQL: %w", err)
	}
	var text string
	err = db.QueryRow(ctx, sql, typ).Scan(&text)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("query to get the text of type %s failed: %w", typ, err)
	}
	return text, nil
}
