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

package keydiff

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pgedge/ace/db/queries"
)

// settingNode is a node that answers only the query for
// track_commit_timestamp.
type settingNode struct {
	queries.DBQuerier
	on  bool
	err error
}

func (n settingNode) QueryRow(context.Context, string, ...any) pgx.Row { return n }

func (n settingNode) Scan(dest ...any) error {
	*dest[0].(*bool) = n.on
	return n.err
}

// TestCommitTSTracked checks that one node with the setting off turns the
// timestamps off for the run, and that an option that needs them is refused
// then with an error that names the option and every such node.
func TestCommitTSTracked(t *testing.T) {
	ctx := context.Background()
	on, off := settingNode{on: true}, settingNode{}

	got, err := CommitTSTracked(ctx, map[string]settingNode{"n1": on, "n2": on}, "2026-01-01T00:00:00Z", "n3")
	if err != nil || !got {
		t.Fatalf("on everywhere: %v, %v", got, err)
	}
	got, err = CommitTSTracked(ctx, map[string]settingNode{"n1": on, "n2": off}, "", " ")
	if err != nil || got {
		t.Fatalf("off on n2: %v, %v", got, err)
	}
	_, err = CommitTSTracked(ctx, map[string]settingNode{"n3": off, "n1": on, "n2": off}, "2026-01-01T00:00:00Z", "n3")
	if err == nil || !strings.Contains(err.Error(), "--until and --against-origin") || !strings.Contains(err.Error(), "n2, n3") {
		t.Fatalf("filters with the setting off: %v", err)
	}
	standby := settingNode{err: &pgconn.PgError{Code: "55000"}}
	got, err = CommitTSTracked(ctx, map[string]settingNode{"n1": on, "n2": standby}, "", "")
	if err != nil || got {
		t.Fatalf("n2 is a standby without timestamps: %v, %v", got, err)
	}
	_, err = CommitTSTracked(ctx, map[string]settingNode{"n1": on, "n2": standby}, "2026-01-01T00:00:00Z", "")
	if err == nil || !strings.Contains(err.Error(), "--until cannot be used") || !strings.Contains(err.Error(), "n2 (a standby") {
		t.Fatalf("filter with a standby without timestamps: %v", err)
	}
	failed := errors.New("connection lost")
	if _, err = CommitTSTracked(ctx, map[string]settingNode{"n1": {err: failed}}, "", ""); !errors.Is(err, failed) || !strings.Contains(err.Error(), "n1") {
		t.Fatalf("failed query: %v", err)
	}
}
