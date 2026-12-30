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
	"os"
	"path/filepath"
	"testing"

	planner "github.com/pgedge/ace/internal/consistency/repair/plan"
	"github.com/pgedge/ace/pkg/types"
	"github.com/stretchr/testify/require"
)

// commitTSTask returns a repair of public.t with a diff result that has the
// commit timestamps or not, and with the repair plan plan, if it is not
// empty.
func commitTSTask(t *testing.T, tracked bool, plan string) *TableRepairTask {
	t.Helper()
	task := NewTableRepairTask()
	task.Schema, task.Table = "public", "t"
	task.Key = []string{"id"}
	task.Cols = []string{"id", "updated_at", "v"}
	task.DiffFilePath = "public_t_diffs"
	task.diff = &diffInput{summary: types.DiffSummary{CommitTSTracked: &tracked}}
	if plan != "" {
		path := filepath.Join(t.TempDir(), "plan.yaml")
		require.NoError(t, os.WriteFile(path, []byte(plan), 0o600))
		p, err := planner.LoadRepairPlanFile(path)
		require.NoError(t, err)
		task.RepairPlan = p
	}
	return task
}

// TestCheckCommitTS_NotTracked checks which repairs of a diff result without
// commit timestamps are refused, and that the error names the option or the
// rule.
func TestCheckCommitTS_NotTracked(t *testing.T) {
	const rules = "version: 1\ntables:\n  public.t:\n    rules:\n"
	for _, c := range []struct {
		name string
		plan string
		want string
	}{
		{"no plan", "", ""},
		{"plan without commit timestamps", rules + `
      - name: newer
        when: "n1.updated_at > n2.updated_at"
        action: {type: keep_n1}
      - diff_type: [row_mismatch]
        action:
          type: custom
          custom_row: {v: "{{n1.v}}"}
          helpers: {pick_freshest: {key: updated_at, tie: n1}}
      - diff_type: [missing_on_n1]
        action: {type: skip, allow_stale_repairs: false}
    default_action: {type: delete, allow_stale_repairs: true}
`, ""},
		{"text that is not a template", rules + `
      - diff_type: [row_mismatch]
        action: {type: custom, custom_row: {v: "see {{n1.commit_ts}}"}}
`, ""},
		{"when", rules + `
      - name: from_n3
        when: "n1.v = 'x' OR n2.node_origin = 'n3'"
        action: {type: skip}
`, "from_n3 of the repair plan reads node_origin and needs"},
		{"pick_freshest", rules + `
      - diff_type: [row_mismatch]
        action: {type: custom, helpers: {pick_freshest: {key: commit_ts, tie: n1}}}
`, "rule_0 of the repair plan reads commit_ts and needs"},
		{"custom_row", rules + `
      - diff_type: [row_mismatch]
        action: {type: custom, custom_row: {updated_at: "{{ n2.commit_ts }}"}}
`, "rule_0 of the repair plan reads commit_ts and needs"},
		{"row override", `
version: 1
tables:
  public.t:
    row_overrides:
      - pk: {id: 1}
        action: {type: keep_n1, allow_stale_repairs: false}
`, "allow_stale_repairs: false in row_override_0 of the repair plan needs"},
		{"global default", `
version: 1
default_action: {type: keep_n2, allow_stale_repairs: false}
tables:
  public.t: {}
`, "allow_stale_repairs: false in global_default of the repair plan needs"},
		{"global default that the table replaces", `
version: 1
default_action: {type: keep_n2, allow_stale_repairs: false}
tables:
  public.t: {default_action: {type: skip}}
`, ""},
		{"another table", `
version: 1
tables:
  public.t: {default_action: {type: skip}}
  public.u: {default_action: {type: keep_n2, allow_stale_repairs: false}}
`, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := commitTSTask(t, false, c.plan).checkCommitTS()
			if c.want == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, c.want)
			require.ErrorContains(t, err, "track_commit_timestamp was off")
		})
	}

	task := commitTSTask(t, false, "")
	task.PreserveOrigin = true
	require.ErrorContains(t, task.checkCommitTS(), "--preserve-origin needs")
}

// A plan that reads a column of the table with the name commit_ts does not
// read the metadata of the row.
func TestCheckCommitTS_TableColumn(t *testing.T) {
	task := commitTSTask(t, false, `
version: 1
tables:
  public.t:
    default_action: {type: custom, helpers: {pick_freshest: {key: commit_ts, tie: n1}}}
`)
	require.Error(t, task.checkCommitTS())
	task.Cols = append(task.Cols, "commit_ts")
	require.NoError(t, task.checkCommitTS())
}

// With the timestamps in the diff result, a repair without a stale check
// asks no node for the setting.
func TestCheckCommitTS_Tracked(t *testing.T) {
	task := commitTSTask(t, true, `
version: 1
tables:
  public.t:
    default_action: {type: custom, helpers: {pick_freshest: {key: commit_ts, tie: n1}}}
`)
	task.PreserveOrigin = true
	require.NoError(t, task.checkCommitTS())
}
