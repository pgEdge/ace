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
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/pgedge/ace/db/queries"
	planner "github.com/pgedge/ace/internal/consistency/repair/plan"
	"github.com/pgedge/ace/internal/consistency/repair/plan/parser"
)

// checkCommitTS refuses a repair that needs the commit timestamps or the
// origins of the rows when the diff result does not have them. Such a repair
// would read NULL for every row and make a wrong choice without a message.
// It also refuses a plan with allow_stale_repairs: false when
// track_commit_timestamp is off on a node of the repair now, because the
// stale check reads the commit timestamp of the current row.
//
// One such rule refuses the whole plan, also if no row of the diff selects
// it, so that a plan is never applied in part.
func (t *TableRepairTask) checkCommitTS() error {
	metadata, stale := t.planCommitTSUse()
	if !t.diff.summary.HasCommitTS() {
		preserve := ""
		if t.PreserveOrigin {
			preserve = "--preserve-origin"
		}
		if need := cmp.Or(preserve, metadata, stale); need != "" {
			return fmt.Errorf("%s needs the commit timestamps and origins of the rows, but diff result %s does not have them: track_commit_timestamp was off on at least one node when the diff ran", need, t.DiffFilePath)
		}
		return nil
	}
	if stale == "" {
		return nil
	}
	off, err := queries.NodesWithoutCommitTS(t.Ctx, t.conns)
	if err != nil {
		return err
	}
	if len(off) > 0 {
		return fmt.Errorf("%s needs the current commit timestamps of the rows, but track_commit_timestamp is off on node(s) %s", stale, strings.Join(off, ", "))
	}
	return nil
}

// planCommitTSUse returns the text for an error about the first part of the
// repair plan that reads commit_ts or node_origin of the rows of the diff,
// and about the first part that has allow_stale_repairs: false. A text is
// empty if there is no such part.
func (t *TableRepairTask) planCommitTSUse() (metadata, stale string) {
	for _, p := range t.planParts() {
		columns := p.columns()
		if i := slices.IndexFunc(columns, t.isMetaColumn); i >= 0 && metadata == "" {
			metadata = fmt.Sprintf("%s of the repair plan reads %s and", p.name, columns[i])
		}
		// A skip writes no row, so allow_stale_repairs has no effect on it.
		if stale == "" && p.action.Type != planner.RepairActionSkip && !allowStaleRepairs(p.action) {
			stale = fmt.Sprintf("allow_stale_repairs: false in %s of the repair plan", p.name)
		}
	}
	return metadata, stale
}

// planPart is a row override, a rule or the default action of a repair plan.
type planPart struct {
	name string
	// when is the condition of a rule, or nil.
	when *parser.WhenExpr
	// changed is columns_changed of a rule.
	changed []string
	// pk is the key of a row override, or nil.
	pk     map[string]planner.PlanValue
	action *planner.RepairPlanAction
}

// planParts returns the parts of the repair plan that apply to the table. A
// default action of the table takes the place of the one of the plan.
func (t *TableRepairTask) planParts() []planPart {
	if t.RepairPlan == nil {
		return nil
	}
	table := t.RepairPlan.Tables[t.Schema+"."+t.Table]
	var parts []planPart
	for i := range table.RowOverrides {
		o := &table.RowOverrides[i]
		parts = append(parts, planPart{name: planRuleName(o.Name, "row_override", i), pk: o.PK, action: &o.Action})
	}
	for i := range table.Rules {
		r := &table.Rules[i]
		parts = append(parts, planPart{name: planRuleName(r.Name, "rule", i), when: r.CompiledWhen(), changed: r.ColumnsChanged, action: &r.Action})
	}
	if table.DefaultAction != nil {
		parts = append(parts, planPart{name: "table_default", action: table.DefaultAction})
	} else if t.RepairPlan.DefaultAction != nil {
		parts = append(parts, planPart{name: "global_default", action: t.RepairPlan.DefaultAction})
	}
	return parts
}

// columns returns the names of the columns whose values p reads: in its
// condition, in the templates of custom_row and as the key of pick_freshest.
// checkPlanColumns refuses a template of a wrong form before.
func (p planPart) columns() []string {
	columns := slices.Clone(p.when.Columns())
	if p.action.Type != planner.RepairActionCustom {
		return columns
	}
	for _, name := range slices.Sorted(maps.Keys(p.action.CustomRow)) {
		if inner, ok := templateOf(p.action.CustomRow[name]); ok {
			if _, column, err := parseTemplate(inner); err == nil {
				columns = append(columns, column)
			}
		}
	}
	if h := p.action.CustomHelpers; h != nil && h.PickFreshest != nil {
		columns = append(columns, h.PickFreshest.Key)
	}
	return columns
}

// isMetaColumn reports whether a repair plan that names column reads the
// metadata of the row. A column of the table with this name comes first.
func (t *TableRepairTask) isMetaColumn(column string) bool {
	_, ok := metaColTypes[column]
	return ok && !slices.Contains(t.Cols, column)
}
