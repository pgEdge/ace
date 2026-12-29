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

package repair

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestRowOrigin checks which rows of a diff result have a replication origin
// and what repair reads from their metadata.
func TestRowOrigin(t *testing.T) {
	const ts = "2024-01-01T12:00:00.123456Z"
	for _, tc := range []struct {
		name string
		meta map[string]any
		want rowOrigin
		err  string
	}{
		{"no metadata", nil, rowOrigin{}, ""},
		{"no origin", map[string]any{"node_origin": nil, "commit_ts": ts}, rowOrigin{}, ""},
		{"written on the node", map[string]any{"node_origin": "local", "commit_ts": ts}, rowOrigin{}, ""},
		{"replicated", map[string]any{"node_origin": "n3", "commit_ts": ts}, rowOrigin{node: "n3", commitTS: time.Date(2024, 1, 1, 12, 0, 0, 123456000, time.UTC)}, ""},
		{"no commit timestamp", map[string]any{"node_origin": "n3", "commit_ts": nil}, rowOrigin{node: "n3"}, ""},
		{"text that is not a timestamp", map[string]any{"node_origin": "n3", "commit_ts": "today"}, rowOrigin{}, "parse commit timestamp"},
		{"number", map[string]any{"node_origin": "n3", "commit_ts": 1704067200.0}, rowOrigin{}, "unsupported commit timestamp type"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := (&diffRow{meta: tc.meta}).origin()
			if tc.err != "" {
				require.ErrorContains(t, err, tc.err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

// TestGroupUpsertsByOrigin checks that rows with the same origin and commit
// timestamp are one group, and that the groups have a fixed order.
func TestGroupUpsertsByOrigin(t *testing.T) {
	row := func(id string) map[string]any { return map[string]any{"id": id} }
	rows := map[string]map[string]any{"1": row("1"), "2": row("2"), "3": row("3"), "4": row("4"), "5": row("5")}
	early := rowOrigin{node: "n2", commitTS: time.Unix(1, 0).UTC()}
	late := rowOrigin{node: "n2", commitTS: time.Unix(2, 0).UTC()}
	other := rowOrigin{node: "n1", commitTS: late.commitTS}

	groups := groupUpsertsByOrigin(rows, map[string]rowOrigin{"1": early, "2": early, "3": late, "4": other})
	require.Equal(t, map[rowOrigin]map[string]map[string]any{
		early: {"1": row("1"), "2": row("2")},
		late:  {"3": row("3")},
		other: {"4": row("4")},
		{}:    {"5": row("5")},
	}, groups)
	require.Equal(t, []rowOrigin{{}, other, early, late}, sortedOrigins(groups))

	require.Equal(t, map[rowOrigin]map[string]map[string]any{{}: rows}, groupUpsertsByOrigin(rows, nil))
}
