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

import "strings"

// RepairOptions are the options of table-repair.
//
// The names in the tags are the names of the options in the HTTP API. The flag
// of the command line is the same name with dashes.
type RepairOptions struct {
	DBName string `json:"dbname"`
	// DiffFilePath is the result directory of a diff, or the JSON report next
	// to it.
	DiffFilePath string `json:"diff_file"`
	// RepairPlanPath is a file with the rules that choose the repair of each
	// row. A repair with a plan needs no source of truth.
	RepairPlanPath string `json:"repair_plan"`
	// SourceOfTruth is the node whose rows are right.
	SourceOfTruth string `json:"source_of_truth"`

	DryRun         bool `json:"dry_run"`
	GenerateReport bool `json:"generate_report"`
	QuietMode      bool `json:"quiet"`

	// InsertOnly inserts the missing rows, without updates and deletes.
	InsertOnly bool `json:"insert_only"`
	// UpsertOnly inserts and updates rows, without deletes.
	UpsertOnly bool `json:"upsert_only"`
	// FixNulls fills the NULL columns of a row on each node with the values of
	// the other nodes.
	FixNulls bool `json:"fix_nulls"`
	// Bidirectional inserts on each node the rows that only the other node has.
	Bidirectional bool `json:"bidirectional"`
	// RecoveryMode allows a repair from a diff of the rows of one origin. If
	// SourceOfTruth is not set, the repair from such a diff chooses it.
	RecoveryMode bool `json:"recovery_mode"`
	// PreserveOrigin writes the rows with the replication origin and the commit
	// timestamp of the source rows, where possible.
	PreserveOrigin bool `json:"preserve_origin"`
	// FireTriggers lets the triggers of the table run for the repaired rows.
	FireTriggers bool `json:"fire_triggers"`
}

// trim removes the spaces around the text options.
func (o *RepairOptions) trim() {
	for _, s := range []*string{&o.DBName, &o.DiffFilePath, &o.RepairPlanPath, &o.SourceOfTruth} {
		*s = strings.TrimSpace(*s)
	}
}

// args returns the options by name, for the repair report and for the record of
// the task. Each of them adds the diff file under its own name.
func (o *RepairOptions) args() map[string]any {
	return map[string]any{
		"dbname":           o.DBName,
		"repair_plan_path": o.RepairPlanPath,
		"source_of_truth":  o.SourceOfTruth,
		"dry_run":          o.DryRun,
		"generate_report":  o.GenerateReport,
		"quiet":            o.QuietMode,
		"insert_only":      o.InsertOnly,
		"upsert_only":      o.UpsertOnly,
		"fix_nulls":        o.FixNulls,
		"bidirectional":    o.Bidirectional,
		"recovery_mode":    o.RecoveryMode,
		"preserve_origin":  o.PreserveOrigin,
		"fire_triggers":    o.FireTriggers,
	}
}
