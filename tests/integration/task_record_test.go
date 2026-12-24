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

package integration

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/internal/consistency/diff"
	"github.com/pgedge/ace/pkg/taskstore"
	"github.com/stretchr/testify/require"
)

// taskRecord is the part of a record of the task store that these tests
// check.
type taskRecord struct {
	Type, Status, Schema, Table, Repset string
}

// readTaskRecords returns all records of the task store in the file path.
func readTaskRecords(t *testing.T, path string) []taskRecord {
	t.Helper()
	require.FileExists(t, path)
	db, err := sql.Open("sqlite", path)
	require.NoError(t, err)
	defer db.Close()
	rows, err := db.Query(`SELECT task_type, task_status, coalesce(schema, ''),
		coalesce(table_name, ''), coalesce(repset_name, '') FROM ace_tasks`)
	require.NoError(t, err)
	defer rows.Close()
	var records []taskRecord
	for rows.Next() {
		var r taskRecord
		require.NoError(t, rows.Scan(&r.Type, &r.Status, &r.Schema, &r.Table, &r.Repset))
		records = append(records, r)
	}
	require.NoError(t, rows.Err())
	return records
}

// TestSchemaDiff_TaskRecordsOfTables checks that the table-diff of each table
// uses the task store settings of the schema-diff: the same database, or no
// record at all.
func TestSchemaDiff_TaskRecordsOfTables(t *testing.T) {
	ctx := context.Background()
	const schemaName, tableName = "task_record_schema", "t"
	for _, pool := range []*pgxpool.Pool{pgCluster.Node1Pool, pgCluster.Node2Pool} {
		t.Cleanup(func() {
			execOK(t, ctx, pool, fmt.Sprintf(`DROP SCHEMA IF EXISTS %s CASCADE`, schemaName))
		})
		_, err := pool.Exec(ctx, fmt.Sprintf(`CREATE SCHEMA %s`, schemaName))
		require.NoError(t, err)
		_, err = pool.Exec(ctx, fmt.Sprintf(`CREATE TABLE %s.%s (id int PRIMARY KEY)`, schemaName, tableName))
		require.NoError(t, err)
	}

	for _, skip := range []bool{false, true} {
		t.Run(fmt.Sprintf("skip_db_update=%v", skip), func(t *testing.T) {
			dir := t.TempDir()
			defaultPath := filepath.Join(dir, "default.db")
			t.Setenv("ACE_TASKS_DB", defaultPath)

			task := newTestSchemaDiffTask(schemaName, fmt.Sprintf("%s,%s", serviceN1, serviceN2))
			task.SkipDBUpdate = skip
			task.TaskStorePath = filepath.Join(dir, "tasks.db")
			require.NoError(t, task.SchemaTableDiff())

			require.NoFileExists(t, defaultPath, "a table was recorded in the default task store")
			if skip {
				require.NoFileExists(t, task.TaskStorePath)
				return
			}
			require.ElementsMatch(t, []taskRecord{
				{Type: taskstore.TaskTypeSchemaDiff, Status: taskstore.StatusCompleted, Schema: schemaName},
				{Type: taskstore.TaskTypeTableDiff, Status: taskstore.StatusCompleted, Schema: schemaName, Table: tableName},
			}, readTaskRecords(t, task.TaskStorePath))
		})
	}
}

// TestRepsetDiff_TaskRecord checks that the record of a repset-diff names the
// replication set, and that its tables are recorded in the same task store.
func TestRepsetDiff_TaskRecord(t *testing.T) {
	const repsetName, tableName = "default", "repset_task_record"
	createRepsetDiffTable(t, tableName, repsetName, false)
	dir := t.TempDir()
	defaultPath := filepath.Join(dir, "default.db")
	t.Setenv("ACE_TASKS_DB", defaultPath)

	task := newTestRepsetDiffTask(repsetName)
	task.SkipDBUpdate = false
	task.TaskStorePath = filepath.Join(dir, "tasks.db")
	require.NoError(t, diff.RepsetDiff(task))

	require.NoFileExists(t, defaultPath, "a table was recorded in the default task store")
	records := readTaskRecords(t, task.TaskStorePath)
	require.Contains(t, records, taskRecord{
		Type: taskstore.TaskTypeRepsetDiff, Status: taskstore.StatusCompleted, Repset: repsetName})
	require.Contains(t, records, taskRecord{
		Type: taskstore.TaskTypeTableDiff, Status: taskstore.StatusCompleted, Schema: testSchema, Table: tableName})
}
