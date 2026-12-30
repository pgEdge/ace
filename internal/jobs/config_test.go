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

package scheduler

import (
	"context"
	"testing"

	"github.com/pgedge/ace/internal/consistency/diff"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/taskstore"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

// jobConfig returns a configuration with one enabled job. args is the args
// section of the job in YAML.
func jobConfig(t *testing.T, target, args string) *config.Config {
	t.Helper()
	var cfg config.Config
	require.NoError(t, yaml.Unmarshal([]byte(`
default_cluster: demo
schedule_jobs:
  - name: job
    `+target+`
    args: `+args+`
schedule_config:
  - job_name: job
    run_frequency: 1h
    enabled: true
`), &cfg))
	return &cfg
}

// Each type of job reads the common arguments and its own arguments.
func TestReadArgs(t *testing.T) {
	cfg := jobConfig(t, "table_name: s.t", `{dbname: app, nodes: "n1,n2", block_size: 5000,
      override_block_size: true, slicer: cutter, concurrency_factor: 1, max_connections: 4,
      block_timeout: 0, run_timeout: 30, compare_unit_size: 3, table_filter: "id > 1",
      output: json, quiet: true, skip_db_update: true, taskstore_path: /tmp/t.db,
      max_diff_rows: 10, max_html_rows: 11, max_html_value_length: 12,
      against_origin: n1, until: 2026-01-02T03:04:05Z}`)
	var args struct {
		commonArgs
		diff.TableDiffOptions
	}
	require.NoError(t, readArgs(cfg.ScheduleJobs[0], &args))
	task := diff.NewTableDiffCmd()
	args.apply(cfg, cfg.ScheduleJobs[0], &task.DiffCommand)

	zero, thirty := 0, 30
	require.Equal(t, "demo", task.ClusterName)
	require.Equal(t, "n1,n2", task.Nodes)
	require.Equal(t, diff.DiffOptions{
		DBName: "app", BlockSize: 5000, OverrideBlockSize: true, Slicer: "cutter",
		ConcurrencyFactor: 1, MaxConnections: 4, BlockTimeout: &zero, RunTimeout: &thirty,
		CompareUnitSize: 3, TableFilter: "id > 1", Output: "json", QuietMode: true,
	}, task.DiffOptions)
	require.Equal(t, taskstore.StoreOptions{SkipDBUpdate: true, TaskStorePath: "/tmp/t.db"}, task.StoreOptions)
	require.Equal(t, diff.TableDiffOptions{
		MaxDiffRows: 10, MaxHTMLRows: 11, MaxHTMLValueLength: 12,
		AgainstOrigin: "n1", Until: "2026-01-02T03:04:05Z",
	}, args.TableDiffOptions)
}

func TestBuildJobsFromConfig(t *testing.T) {
	for _, tc := range []struct{ name, target, args, want string }{
		{"table without arguments", "table_name: s.t", "", ""},
		{"schema", "schema_name: s", "{skip_tables: a, skip_file: f, compare: data, block_timeout: 5}", ""},
		{"repset", "repset_name: r", "{skip_tables: s.a, run_timeout: 5}", ""},

		{"unknown argument", "table_name: s.t", "{blok_size: 5}", `scheduler: job "job": args: unknown option "blok_size"`},
		{"argument of another command", "repset_name: r", "{until: x}", `unknown option "until"`},
		{"wrong type", "schema_name: s", `{block_size: "5000"}`, `option "block_size": expected an integer, got string`},
		{"list of nodes", "schema_name: s", "{nodes: [n1, n2]}", `option "nodes": expected a string in quotes, got array`},
		{"null nodes", "table_name: s.t", "{nodes: null}", ""},
		{"empty nodes of a table", "table_name: s.t", `{nodes: ""}`, `the list of nodes "" names no node`},
		{"empty nodes of a schema", "schema_name: s", `{nodes: ""}`, `the list of nodes "" names no node`},
		{"empty nodes of a repset", "repset_name: r", `{nodes: ""}`, `the list of nodes "" names no node`},
		{"origin id in quotes", "table_name: s.t", `{against_origin: "3"}`, ""},
		{"origin id without quotes", "table_name: s.t", "{against_origin: 3}", `option "against_origin": expected a string in quotes, got number`},
		{"ddl_only", "schema_name: s", "{ddl_only: true}", "a schedule cannot be used with"},
		{"structure", "schema_name: s", "{compare: structure}", "a schedule cannot be used with"},

		{"negative block size", "table_name: s.t", "{block_size: -1}", `scheduler: job "job": block row size should be > 0`},
		{"negative concurrency", "schema_name: s", "{concurrency_factor: -1}", "concurrency_factor, must be > 0"},
		{"negative diff rows", "table_name: s.t", "{max_diff_rows: -1}", "max_diff_rows must be >= 0"},
		{"negative html rows", "table_name: s.t", "{max_html_rows: -1}", "max_html_rows must be >= 0"},
		{"negative html value length", "table_name: s.t", "{max_html_value_length: -1}", "max_html_value_length must be >= 0"},
		{"negative run timeout", "schema_name: s", "{run_timeout: -1}", "run_timeout must be >= 0"},
		{"negative block timeout", "repset_name: r", "{block_timeout: -1}", "block_timeout must be >= 0"},
		{"wrong slicer", "table_name: s.t", "{slicer: bogus}", "unknown slicer"},
		{"wrong output", "repset_name: r", "{output: xml}", "invalid output"},
		{"wrong compare", "schema_name: s", "{compare: bogus}", `invalid --compare value "bogus"`},
		{"wrong time", "table_name: s.t", "{until: yesterday}", "invalid value for --until"},
		{"one node", "table_name: s.t", "{nodes: n1}", "table-diff needs at least two nodes"},
		{"one node of a set", "repset_name: r", "{nodes: n1}", "repset-diff needs at least two nodes"},
		{"table without a schema", "table_name: t", "", "must be of form 'schema.table_name'"},
		{"table with an empty schema", "table_name: .t", "", "must be of form 'schema.table_name'"},
		{"skipped table of another schema", "schema_name: s", "{skip_tables: other.t}", `does not match target schema "s"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			jobs, err := BuildJobsFromConfig(jobConfig(t, tc.target, tc.args))
			if tc.want != "" {
				require.ErrorContains(t, err, tc.want)
				return
			}
			require.NoError(t, err)
			require.Len(t, jobs, 1)
			require.Equal(t, "job", jobs[0].Name)
		})
	}
}

// A job is checked with the configuration that it is built from, also when
// another configuration is active.
func TestJobIsCheckedWithItsConfig(t *testing.T) {
	prev := config.Get()
	t.Cleanup(func() { config.Set(prev) })
	active := &config.Config{}
	active.TableDiff.MaxBlockSize = 100
	config.Set(active)

	cfg := jobConfig(t, "table_name: s.t", "{block_size: 5000}")
	_, err := BuildJobsFromConfig(cfg)
	require.NoError(t, err)

	cfg.TableDiff.MaxBlockSize = 1000
	_, err = BuildJobsFromConfig(cfg)
	require.ErrorContains(t, err, "block row size should be <= 1000")
}

// A job of every type is refused if the configuration has a limit of the HTML
// report that the table-diff of a table does not accept.
func TestJobRefusesWrongHTMLLimits(t *testing.T) {
	for _, target := range []string{"table_name: s.t", "schema_name: s", "repset_name: r"} {
		cfg := jobConfig(t, target, "{output: none}")
		cfg.TableDiff.MaxHTMLRows = -1
		_, err := BuildJobsFromConfig(cfg)
		require.ErrorContains(t, err, "table_diff.max_html_rows in the config must be >= 0", target)

		cfg.TableDiff.MaxHTMLRows = 0
		cfg.TableDiff.MaxHTMLValueLength = -1
		_, err = BuildJobsFromConfig(cfg)
		require.ErrorContains(t, err, "table_diff.max_html_value_length in the config must be >= 0", target)
	}
}

// A run of a job reads the file with the tables to skip. The error names the
// step that failed.
func TestJobReadsSkipFile(t *testing.T) {
	for _, target := range []string{"schema_name: s", "repset_name: r"} {
		jobs, err := BuildJobsFromConfig(jobConfig(t, target, "{skip_file: no-such-file}"))
		require.NoError(t, err)
		require.ErrorContains(t, jobs[0].Task(context.Background()),
			"checks failed: could not open skip file", target)
	}
}
