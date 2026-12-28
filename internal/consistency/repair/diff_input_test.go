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
	"context"
	"path/filepath"
	"testing"

	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/types"
	"github.com/stretchr/testify/require"
)

// storedRows writes a diff result of public.t with rows on n1 only and reads
// it as table-repair does.
func storedRows(t *testing.T, rows ...types.OrderedMap) (*diffInput, error) {
	t.Helper()
	paths, err := utils.StoreDiffOutput(context.Background(), types.DiffOutput{
		NodeDiffs: map[string]types.DiffByNodePair{"n1/n2": {Rows: map[string][]types.OrderedMap{"n1": rows}}},
		Summary:   types.DiffSummary{Schema: "public", Table: "t", PrimaryKey: []string{"id"}, Nodes: []string{"n1", "n2"}},
	}, filepath.Join(t.TempDir(), "public_t_diffs-20260101000000"), 0, utils.DiffReportOptions{})
	require.NoError(t, err)
	return readDiffResult(paths.Dir)
}

// TestDiffRowColumnsNamedAsMetadata checks that columns of the table named
// commit_ts and node_origin and the metadata of the row do not mix.
func TestDiffRowColumnsNamedAsMetadata(t *testing.T) {
	in, err := storedRows(t, types.OrderedMap{
		{Key: "commit_ts", Value: "1999-05-05"},
		{Key: "id", Value: "1"},
		{Key: "node_origin", Value: "site-7"},
		{Key: utils.RowMetadataKey, Value: map[string]any{"commit_ts": "2026-01-02T03:04:05Z", "node_origin": "n3"}},
	})
	require.NoError(t, err)
	row := in.pairs[0].entries[0].row1

	require.Equal(t, map[string]any{"commit_ts": "1999-05-05", "id": "1", "node_origin": "site-7"},
		utils.StripSpockMetadata(utils.OrderedMapToMap(row)))
	require.Equal(t, map[string]any{"commit_ts": "2026-01-02T03:04:05Z", "node_origin": "n3"}, rowMetadata(row))
	origin := extractOriginInfoFromRow(row)
	require.Equal(t, "n3", origin.nodeOrigin)
	require.Equal(t, 2026, origin.commitTS.Year())
}

// TestReadDiffResultRefusesRowWithoutColumn checks that a row without a value
// for a column of the manifest is refused, and that a NULL is a value.
func TestReadDiffResultRefusesRowWithoutColumn(t *testing.T) {
	full := types.OrderedMap{{Key: "id", Value: "1"}, {Key: "v", Value: nil}}
	_, err := storedRows(t, full, types.OrderedMap{{Key: "v", Value: "x"}, {Key: "id", Value: "2"}})
	require.NoError(t, err)

	_, err = storedRows(t, full, types.OrderedMap{{Key: "id", Value: "2"}})
	require.ErrorContains(t, err, "a row has no value for the column v, run the diff again")
}
