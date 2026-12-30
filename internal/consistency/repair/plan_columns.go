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
	"strings"

	planner "github.com/pgedge/ace/internal/consistency/repair/plan"
)

// checkPlanColumns refuses a repair plan that names a column the table does
// not have, a row override whose pk is not the primary key, and a template
// of a wrong form. Such a name reads as NULL or never matches, so with a
// typo a rule would match every row or no row, without a message.
//
// One such name refuses the whole plan, also if no row of the diff selects
// the rule, so that a plan is never applied in part.
func (t *TableRepairTask) checkPlanColumns() error {
	for _, p := range t.planParts() {
		if err := t.checkOverrideKey(p); err != nil {
			return err
		}
		if err := checkTemplateForms(p); err != nil {
			return err
		}
		// The metadata of a row can be read, but it is not a part of the
		// table: it never counts as changed and cannot be written.
		for _, c := range p.columns() {
			if !t.isMetaColumn(c) && !slices.Contains(t.Cols, c) {
				return t.unknownPlanColumn(p, c)
			}
		}
		for _, c := range p.tableColumns() {
			if !slices.Contains(t.Cols, c) {
				return t.unknownPlanColumn(p, c)
			}
		}
	}
	return nil
}

// checkOverrideKey refuses a row override whose pk does not name exactly the
// columns of the primary key: it would match no row.
func (t *TableRepairTask) checkOverrideKey(p planPart) error {
	if p.pk == nil {
		return nil
	}
	got := slices.Sorted(maps.Keys(p.pk))
	if slices.Equal(got, slices.Sorted(slices.Values(t.Key))) {
		return nil
	}
	return fmt.Errorf("%s of the repair plan has the pk columns (%s), but table %s.%s has the primary key (%s)",
		p.name, strings.Join(got, ", "), t.Schema, t.Table, strings.Join(t.Key, ", "))
}

// checkTemplateForms refuses a template of custom_row that is not
// {{n1.column}} or {{n2.column}}.
func checkTemplateForms(p planPart) error {
	if p.action.Type != planner.RepairActionCustom {
		return nil
	}
	for _, name := range slices.Sorted(maps.Keys(p.action.CustomRow)) {
		inner, ok := templateOf(p.action.CustomRow[name])
		if !ok {
			continue
		}
		if _, _, err := parseTemplate(inner); err != nil {
			return fmt.Errorf("%s of the repair plan: custom_row.%s: %w", p.name, name, err)
		}
	}
	return nil
}

// tableColumns returns the names in p that can only be columns of the table:
// those of columns_changed and the columns that custom_row sets.
func (p planPart) tableColumns() []string {
	if p.action.Type != planner.RepairActionCustom {
		return p.changed
	}
	return slices.Concat(p.changed, slices.Sorted(maps.Keys(p.action.CustomRow)))
}

// unknownPlanColumn returns the error about column in the part p. t.Cols has
// no generated columns, and neither have the rows of the diff.
func (t *TableRepairTask) unknownPlanColumn(p planPart, column string) error {
	return fmt.Errorf("%s of the repair plan names the column %q, but table %s.%s has no such column that ACE compares",
		p.name, column, t.Schema, t.Table)
}
