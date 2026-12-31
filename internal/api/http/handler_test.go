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

package server

import (
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/taskstore"
	"github.com/pgedge/ace/pkg/types"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

// testServer returns a server with an open task store. The configuration has
// the cluster demo with two nodes on a port where nothing listens.
func testServer(t *testing.T) *APIServer {
	t.Helper()
	dir := t.TempDir()
	service := filepath.Join(dir, "pg_service.conf")
	require.NoError(t, os.WriteFile(service, []byte(
		"[demo.n1]\nhost=127.0.0.1\nport=1\ndbname=ace\nuser=ace\n"+
			"[demo.n2]\nhost=127.0.0.1\nport=1\ndbname=ace\nuser=ace\n"), 0o600))
	t.Setenv("ACE_PGSERVICEFILE", service)

	cfg := &config.Config{DefaultCluster: "demo"}
	cfg.TableDiff.MinBlockSize = 1000
	cfg.TableDiff.MaxBlockSize = 100000
	cfg.MTree.Diff.MinBlockSize = 1000
	cfg.MTree.Diff.MaxBlockSize = 100000
	old := config.Get()
	config.Set(cfg)
	t.Cleanup(func() { config.Set(old) })

	store, err := taskstore.New(filepath.Join(dir, "tasks.db"))
	require.NoError(t, err)
	s := &APIServer{taskStore: store, jobCtx: context.Background()}
	t.Cleanup(func() {
		s.wg.Wait()
		store.Close()
	})
	return s
}

// call sends body to the handler of path as the client with the given role.
func call(s *APIServer, method, path, role, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r = r.WithContext(context.WithValue(r.Context(), clientContextKey{}, clientInfo{role: role}))
	w := httptest.NewRecorder()
	s.taskHandlers()[path].ServeHTTP(w, r)
	return w
}

// errorOf returns the text of the error in the answer.
func errorOf(t *testing.T, w *httptest.ResponseRecorder) string {
	t.Helper()
	var body map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
	msg, _ := body["error"].(string)
	return msg
}

// validBodies has a request with all required fields for each path.
var validBodies = map[string]string{
	"/api/v1/table-diff":           `{"table": "s.t"}`,
	"/api/v1/table-rerun":          `{"diff_file": "missing"}`,
	"/api/v1/table-repair":         `{"table": "s.t", "diff_file": "missing", "source_of_truth": "n1"}`,
	"/api/v1/spock-diff":           `{}`,
	"/api/v1/schema-diff":          `{"schema": "s"}`,
	"/api/v1/repset-diff":          `{"repset": "r"}`,
	"/api/v1/mtree/init":           `{}`,
	"/api/v1/mtree/teardown":       `{"force": true}`,
	"/api/v1/mtree/teardown-table": `{"table": "s.t"}`,
	"/api/v1/mtree/build":          `{"table": "s.t"}`,
	"/api/v1/mtree/update":         `{"table": "s.t"}`,
	"/api/v1/mtree/diff":           `{"table": "s.t"}`,
}

// Every path that starts a task answers the same way to a request that it
// cannot accept.
func TestTaskHandlersRefuseBadRequests(t *testing.T) {
	s := testServer(t)
	require.Len(t, s.taskHandlers(), len(validBodies))
	for path, body := range validBodies {
		t.Run(path, func(t *testing.T) {
			w := call(s, http.MethodGet, path, "app", "")
			require.Equal(t, http.StatusMethodNotAllowed, w.Code)
			require.Equal(t, http.MethodPost, w.Header().Get("Allow"))
			require.Equal(t, "only POST is supported", errorOf(t, w))

			for _, broken := range []string{"", "{", "[]", `{"nodes": "n1"}`} {
				w = call(s, http.MethodPost, path, "app", broken)
				require.Equal(t, http.StatusBadRequest, w.Code, broken)
			}

			w = call(s, http.MethodPost, path, " ", body)
			require.Equal(t, http.StatusUnauthorized, w.Code)
			require.Equal(t, "client identity unavailable", errorOf(t, w))

			noStore := &APIServer{jobCtx: context.Background()}
			w = call(noStore, http.MethodPost, path, "app", body)
			require.Equal(t, http.StatusServiceUnavailable, w.Code)
			require.Equal(t, "task store unavailable", errorOf(t, w))
		})
	}
}

func TestTaskHandlersRequireCluster(t *testing.T) {
	s := testServer(t)
	config.Set(&config.Config{})
	for path, body := range validBodies {
		w := call(s, http.MethodPost, path, "app", body)
		require.Equal(t, http.StatusBadRequest, w.Code, path)
		require.Equal(t, "cluster is required", errorOf(t, w), path)
	}
}

func TestTaskHandlersRequireFields(t *testing.T) {
	s := testServer(t)
	for path, want := range map[string]string{
		"/api/v1/table-diff":           "table is required",
		"/api/v1/table-rerun":          "diff_file is required",
		"/api/v1/table-repair":         "table is required",
		"/api/v1/schema-diff":          "schema is required",
		"/api/v1/repset-diff":          "repset is required",
		"/api/v1/mtree/teardown-table": "table is required",
		"/api/v1/mtree/build":          "table is required",
		"/api/v1/mtree/update":         "table is required",
		"/api/v1/mtree/diff":           "table is required",
	} {
		w := call(s, http.MethodPost, path, "app", `{}`)
		require.Equal(t, http.StatusBadRequest, w.Code, path)
		require.Equal(t, want, errorOf(t, w), path)
	}
	w := call(s, http.MethodPost, "/api/v1/table-repair", "app", `{"table": "s.t"}`)
	require.Equal(t, http.StatusBadRequest, w.Code)
	require.Equal(t, "diff_file is required", errorOf(t, w))
}

// A request with a wrong option or an unreachable node gets the error before
// a task starts.
func TestTaskHandlersCheckBeforeStart(t *testing.T) {
	s := testServer(t)
	for _, tc := range []struct{ path, body, want string }{
		{"/api/v1/table-diff", `{"table": "s.t", "block_size": 5}`, "block row size should be >= 1000"},
		{"/api/v1/schema-diff", `{"schema": "s", "slicer": "bogus"}`, "bogus"},
		{"/api/v1/repset-diff", `{"repset": "r", "concurrency_factor": 9}`, "concurrency_factor"},
		{"/api/v1/table-rerun", `{"diff_file": "d", "output": "xml"}`, "invalid output"},
		{"/api/v1/table-repair", validBodies["/api/v1/table-repair"], "missing"},
		{"/api/v1/table-diff", `{"table": "s.t"}`, "node n1"},
		{"/api/v1/schema-diff", `{"schema": "s"}`, "node n1"},
		{"/api/v1/repset-diff", `{"repset": "r"}`, "node n1"},
		{"/api/v1/mtree/build", `{"table": "s.t", "block_size": 5}`, "block size should be >= 1000"},
	} {
		w := call(s, http.MethodPost, tc.path, "app", tc.body)
		require.Equal(t, http.StatusBadRequest, w.Code, tc.path+tc.body)
		require.Contains(t, errorOf(t, w), tc.want, tc.path+tc.body)
	}

	// The error of the hold can have details of the connection, so the
	// answer has a fixed text.
	w := call(s, http.MethodPost, "/api/v1/mtree/teardown-table", "app", `{"table": "s.t"}`)
	require.Equal(t, http.StatusInternalServerError, w.Code)
	require.Equal(t, "unable to take the tables of the mtree task", errorOf(t, w))
}

// An accepted request gets the ID of its task, and the task goes on after the
// answer.
func TestTaskHandlersStartTask(t *testing.T) {
	s := testServer(t)
	for _, path := range []string{"/api/v1/table-rerun", "/api/v1/spock-diff", "/api/v1/mtree/init", "/api/v1/mtree/teardown"} {
		w := call(s, http.MethodPost, path, "app", validBodies[path])
		require.Equal(t, http.StatusAccepted, w.Code, w.Body.String())
		var answer taskSubmissionResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &answer))
		require.Equal(t, "QUEUED", answer.Status)
		require.NotEmpty(t, answer.TaskID)

		s.wg.Wait()
		rec, err := s.taskStore.Get(answer.TaskID)
		require.NoError(t, err, path)
		require.Equal(t, taskstore.StatusFailed, rec.Status, path)
		require.Equal(t, "demo", rec.ClusterName, path)
	}

	s.jobCtx = nil
	w := call(s, http.MethodPost, "/api/v1/table-rerun", "app", validBodies["/api/v1/table-rerun"])
	require.Equal(t, http.StatusInternalServerError, w.Code)
	require.Equal(t, "unable to enqueue task", errorOf(t, w))
}

// Every handler refuses an option that it does not know, and a value of a
// wrong type.
func TestTaskHandlersRefuseWrongOptions(t *testing.T) {
	s := testServer(t)
	for path := range validBodies {
		w := call(s, http.MethodPost, path, "app", `{"no_such_option": 1}`)
		require.Equal(t, http.StatusBadRequest, w.Code, path)
		require.Equal(t, `unknown option "no_such_option"`, errorOf(t, w), path)

		w = call(s, http.MethodPost, path, "app", `{"nodes": "n1,n2"}`)
		require.Equal(t, http.StatusBadRequest, w.Code, path)
		require.Equal(t, `option "nodes": expected a list of strings, got string`, errorOf(t, w), path)
	}
	// The server decides where the record of a task goes.
	for _, option := range []string{`"skip_db_update": true`, `"taskstore_path": "/tmp/x"`} {
		w := call(s, http.MethodPost, "/api/v1/table-diff", "app", `{"table": "s.t", `+option+`}`)
		require.Equal(t, http.StatusBadRequest, w.Code)
		require.Contains(t, errorOf(t, w), "unknown option")
	}
}

// Each group of options of a request reaches the command: a wrong value in it
// stops the command before the first connection.
func TestDiffRequestsPassAllOptions(t *testing.T) {
	s := testServer(t)
	for _, tc := range []struct{ path, body, want string }{
		{"/api/v1/table-diff", `{"table": "s.t", "nodes": ["n1", "n9"]}`, "n9"},
		{"/api/v1/table-diff", `{"table": "s.t", "run_timeout": -1}`, "run_timeout must be >= 0"},
		{"/api/v1/table-diff", `{"table": "s.t", "max_html_rows": -1}`, "max_html_rows must be >= 0"},
		{"/api/v1/table-rerun", `{"diff_file": "d", "run_timeout": -1}`, "run_timeout must be >= 0"},
		{"/api/v1/schema-diff", `{"schema": "s", "run_timeout": -1}`, "run_timeout must be >= 0"},
		{"/api/v1/schema-diff", `{"schema": "s", "compare": "bogus"}`, "bogus"},
		{"/api/v1/schema-diff", `{"schema": "s", "skip_file": "no-such-file"}`, "no-such-file"},
		{"/api/v1/repset-diff", `{"repset": "r", "run_timeout": -1}`, "run_timeout must be >= 0"},
		{"/api/v1/repset-diff", `{"repset": "r", "skip_file": "no-such-file"}`, "no-such-file"},
	} {
		w := call(s, http.MethodPost, tc.path, "app", tc.body)
		require.Equal(t, http.StatusBadRequest, w.Code, tc.body)
		require.Contains(t, errorOf(t, w), tc.want, tc.body)
	}
}

// The result of a diff of the rows of one origin can be repaired only with
// recovery_mode. The spaces around a text option have no meaning.
func TestTableRepairOptions(t *testing.T) {
	s := testServer(t)
	storeDiff := func(againstOrigin string) string {
		paths, err := utils.StoreDiffOutput(context.Background(), types.DiffOutput{
			FormatVersion: types.DiffFormatVersion,
			NodeDiffs: map[string]types.DiffByNodePair{"n1/n2": {Rows: map[string][]types.OrderedMap{
				"n1": {{{Key: "id", Value: "1"}}},
			}}},
			Summary: types.DiffSummary{Schema: "s", Table: "t", Nodes: []string{"n1", "n2"},
				PrimaryKey: []string{"id"}, AgainstOrigin: againstOrigin},
		}, filepath.Join(t.TempDir(), "s_t_diffs-20260101000000"), 0, utils.DiffReportOptions{})
		require.NoError(t, err)
		return paths.Dir
	}
	repair := func(dir, options, want string) {
		t.Helper()
		w := call(s, http.MethodPost, "/api/v1/table-repair", "app",
			`{"table": "s.t", "diff_file": " `+dir+` ", `+options+`}`)
		require.Equal(t, http.StatusBadRequest, w.Code, options)
		require.Contains(t, errorOf(t, w), want, options)
	}
	ofOrigin := storeDiff("n3")

	for options, want := range map[string]string{
		`"source_of_truth": "n1"`:                              "origin-scoped",
		`"source_of_truth": " n1 ", "recovery_mode": true`:     "node n1",
		`"source_of_truth": "n9", "recovery_mode": true`:       "'n9' not found",
		`"insert_only": true, "upsert_only": true`:             "insert_only and upsert_only cannot be used together",
		`"repair_plan": "no-such-plan", "recovery_mode": true`: "no-such-plan",
	} {
		repair(ofOrigin, options, want)
	}
	// Without an origin in the diff, ACE cannot choose the source of truth.
	repair(storeDiff(""), `"recovery_mode": true`, "source_of_truth is required")
}

// A request takes the options that it does not give from the configuration
// that is active when it comes.
func TestRequestUsesActiveConfig(t *testing.T) {
	s := testServer(t)
	cfg := *config.Get()
	cfg.TableDiff.DiffBlockSize = 200000
	config.Set(&cfg)
	w := call(s, http.MethodPost, "/api/v1/schema-diff", "app", `{"schema": "s"}`)
	require.Equal(t, http.StatusBadRequest, w.Code)
	require.Contains(t, errorOf(t, w), "block row size should be <= 100000")

	cfg.TableDiff.RunTimeout = -1
	w = call(s, http.MethodPost, "/api/v1/table-rerun", "app", `{"diff_file": "d"}`)
	require.Equal(t, http.StatusBadRequest, w.Code)
	require.Contains(t, errorOf(t, w), "run_timeout must be >= 0")
}

func TestMtreeDefaultBlockSize(t *testing.T) {
	require.Equal(t, config.DefaultBlockSize, resolveMtreeBlockSize(0))
	require.Equal(t, 700, resolveMtreeBlockSize(700))
}

// optionNames returns the names of the options in the struct t and in the
// structs that it embeds.
func optionNames(t reflect.Type) []string {
	var names []string
	for i := range t.NumField() {
		f := t.Field(i)
		if f.Anonymous {
			names = append(names, optionNames(f.Type)...)
		} else if tag := f.Tag.Get("json"); tag != "-" {
			names = append(names, tag)
		}
	}
	return names
}

// The API reference has the same options as the requests.
func TestOpenAPIHasAllOptions(t *testing.T) {
	data, err := os.ReadFile("../../../docs/openapi.yaml")
	require.NoError(t, err)
	var doc struct {
		Components struct {
			Schemas map[string]struct {
				Properties map[string]any
			}
		}
	}
	require.NoError(t, yaml.Unmarshal(data, &doc))

	for name, req := range map[string]any{
		"TableDiffRequest":     tableDiffRequest{},
		"TableRerunRequest":    tableRerunRequest{},
		"TableRepairRequest":   tableRepairRequest{},
		"SpockDiffRequest":     spockDiffRequest{},
		"SchemaDiffRequest":    schemaDiffRequest{},
		"RepsetDiffRequest":    repsetDiffRequest{},
		"MtreeClusterRequest":  mtreeClusterRequest{},
		"MtreeTeardownRequest": mtreeTeardownRequest{},
		"MtreeTableRequest":    mtreeTableRequest{},
		"MtreeBuildRequest":    mtreeBuildRequest{},
		"MtreeUpdateRequest":   mtreeUpdateRequest{},
		"MtreeDiffRequest":     mtreeDiffRequest{},
	} {
		got := slices.Collect(maps.Keys(doc.Components.Schemas[name].Properties))
		require.ElementsMatch(t, optionNames(reflect.TypeOf(req)), got, name)
	}
}
