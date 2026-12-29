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
	"fmt"
	"maps"
	"slices"

	planner "github.com/pgedge/ace/internal/consistency/repair/plan"
)

// checkPlanColumns refuses a repair plan that names a column the table does
// not have. Such a name reads as NULL or never matches, so with a typo a
// rule would match every row or no row, without a message.
//
// One such name refuses the whole plan, also if no row of the diff selects
// the rule, so that a plan is never applied in part.
func (t *TableRepairTask) checkPlanColumns() error {
	for _, p := range t.planParts() {
		// The metadata of a row can be read, but it is not a part of the
		// table: it never counts as changed and cannot be written.
		for _, c := range p.columns() {
			// A template without a column has a wrong form. It is refused
			// when it is resolved for a row.
			if c != "" && !t.isMetaColumn(c) && !slices.Contains(t.Cols, c) {
				return t.unknownPlanColumn(p, c)
			}
		}
		named := slices.Clone(p.changed)
		if p.action.Type == planner.RepairActionCustom {
			named = slices.AppendSeq(named, maps.Keys(p.action.CustomRow))
			slices.Sort(named)
		}
		for _, c := range named {
			if !slices.Contains(t.Cols, c) {
				return t.unknownPlanColumn(p, c)
			}
		}
	}
	return nil
}

// unknownPlanColumn returns the error about column in the part p. t.Cols has
// no generated columns, and neither have the rows of the diff.
func (t *TableRepairTask) unknownPlanColumn(p planPart, column string) error {
	return fmt.Errorf("%s of the repair plan names the column %q, but table %s.%s has no such column that ACE compares",
		p.name, column, t.Schema, t.Table)
}
