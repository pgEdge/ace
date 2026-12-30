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

	"github.com/stretchr/testify/require"
)

// TestCheckPlanColumns checks that a plan with a column that public.t does
// not have is refused in each place that names a column, and that the error
// names the table, the rule and the column.
func TestCheckPlanColumns(t *testing.T) {
	const rules = "version: 1\ntables:\n  public.t:\n    rules:\n"
	for _, c := range []struct {
		name         string
		plan         string
		part, column string
	}{
		{"no plan", "", "", ""},
		{"only columns of the table and metadata", rules + `
      - when: "n1.v = 'x' AND n2.commit_ts > n1.updated_at OR n1.node_origin IS NULL"
        columns_changed: [v, updated_at]
        action:
          type: custom
          custom_row: {v: "{{n1.v}}", updated_at: "{{ n2.commit_ts }}"}
          helpers: {pick_freshest: {key: commit_ts, tie: n1}}
      - pk_in: [{equals: [1]}]
        action: {type: custom, helpers: {pick_freshest: {key: updated_at, tie: n1}}}
`, "", ""},
		{"when", rules + `
      - name: drop_without_v
        when: "n2.v IS NULL OR n2.vv IS NULL"
        action: {type: delete}
`, "drop_without_v", "vv"},
		{"columns_changed", rules + `
      - columns_changed: [v, vv]
        action: {type: keep_n1}
`, "rule_0", "vv"},
		{"metadata in columns_changed", rules + `
      - columns_changed: [commit_ts]
        action: {type: keep_n1}
`, "rule_0", "commit_ts"},
		{"custom_row column", rules + `
      - diff_type: [row_mismatch]
        action: {type: custom, custom_row: {vv: "x"}}
`, "rule_0", "vv"},
		{"custom_row template", rules + `
      - diff_type: [row_mismatch]
        action: {type: custom, custom_row: {v: "{{n1.vv}}"}}
`, "rule_0", "vv"},
		{"pick_freshest", rules + `
      - diff_type: [row_mismatch]
        action: {type: custom, helpers: {pick_freshest: {key: updated, tie: n1}}}
`, "rule_0", "updated"},
		{"row override", `
version: 1
tables:
  public.t:
    row_overrides:
      - name: fix_one
        pk: {id: 1}
        action: {type: custom, custom_row: {vv: "x"}}
`, "fix_one", "vv"},
		{"table default", `
version: 1
tables:
  public.t: {default_action: {type: custom, custom_row: {vv: "x"}}}
`, "table_default", "vv"},
		{"global default", `
version: 1
default_action: {type: custom, custom_row: {vv: "x"}}
tables:
  public.t: {}
`, "global_default", "vv"},
		{"global default that the table replaces", `
version: 1
default_action: {type: custom, custom_row: {vv: "x"}}
tables:
  public.t: {default_action: {type: skip}}
`, "", ""},
		{"another table", `
version: 1
tables:
  public.t: {default_action: {type: skip}}
  public.u: {default_action: {type: custom, custom_row: {vv: "x"}}}
`, "", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := commitTSTask(t, true, c.plan).checkPlanColumns()
			if c.column == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, c.part+" of the repair plan names the column \""+c.column+"\"")
			require.ErrorContains(t, err, "public.t")
		})
	}
}

// TestCheckPlanColumns_OverrideKey checks that the pk of a row override must
// name exactly the columns of the primary key.
func TestCheckPlanColumns_OverrideKey(t *testing.T) {
	for _, c := range []struct {
		name string
		key  []string
		pk   string
		want string
	}{
		{"key", []string{"id"}, "{id: 1}", ""},
		{"composite key in another order", []string{"id", "v"}, "{v: a, id: 1}", ""},
		{"misspelled", []string{"id"}, "{idd: 1}", "has the pk columns (idd), but table public.t has the primary key (id)"},
		{"incomplete", []string{"id", "v"}, "{id: 1}", "has the pk columns (id), but table public.t has the primary key (id, v)"},
		{"column outside the key", []string{"id"}, "{id: 1, v: a}", "has the pk columns (id, v), but table public.t has the primary key (id)"},
	} {
		t.Run(c.name, func(t *testing.T) {
			task := commitTSTask(t, true, `
version: 1
tables:
  public.t:
    default_action: {type: keep_n1}
    row_overrides:
      - pk: `+c.pk+`
        action: {type: skip}
`)
			task.Key = c.key
			err := task.checkPlanColumns()
			if c.want == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, "row_override_0 of the repair plan "+c.want)
		})
	}
}

// TestCheckPlanColumns_TemplateForm checks that a template of a wrong form is
// refused before any row is read.
func TestCheckPlanColumns_TemplateForm(t *testing.T) {
	for _, template := range []string{"{{v}}", "{{n3.v}}", "{{n1.a.b}}", "{{n1.}}", "{{}}"} {
		t.Run(template, func(t *testing.T) {
			err := commitTSTask(t, true, `
version: 1
tables:
  public.t:
    rules:
      - name: merge
        diff_type: [row_mismatch]
        action: {type: custom, custom_row: {v: "`+template+`"}}
`).checkPlanColumns()
			require.ErrorContains(t, err, "merge of the repair plan: custom_row.v: template "+template+" is not {{n1.column}} or {{n2.column}}")
		})
	}
}
