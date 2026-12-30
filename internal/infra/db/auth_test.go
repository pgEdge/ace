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

package auth

import (
	"bytes"
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/charmbracelet/log"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/logger"
	"github.com/pgedge/ace/pkg/types"
)

// requireOutputSettings checks that params holds every output setting with
// its fixed value, and holds no other key with the same name in another
// case.
func requireOutputSettings(t *testing.T, params map[string]string) {
	t.Helper()
	for name, want := range outputSettings {
		if got, ok := params[name]; !ok || got != want {
			t.Errorf("setting %s: got %q (present: %v), want %q", name, got, ok, want)
		}
	}
	for key := range params {
		lower := strings.ToLower(key)
		if _, ok := outputSettings[lower]; ok && key != lower {
			t.Errorf("key %q duplicates the output setting %q", key, lower)
		}
	}
}

func TestApplyOutputSettingsReplacesKeysInAnyCase(t *testing.T) {
	params := map[string]string{
		"TimeZone":         "Europe/Berlin",
		"DATESTYLE":        "SQL, DMY",
		"timezone":         "America/New_York",
		"application_name": "keep-me",
	}
	applyOutputSettings(params)
	requireOutputSettings(t, params)
	if params["application_name"] != "keep-me" {
		t.Errorf("application_name changed to %q", params["application_name"])
	}
}

func TestApplyOutputSettingsNilSafeThroughEnsure(t *testing.T) {
	params := ensureRuntimeParams(nil)
	applyOutputSettings(params)
	requireOutputSettings(t, params)
}

// The settings must be sent even when no ace.yaml is loaded: they decide
// the row hashes, not a user preference. The PGTZ and PGOPTIONS variables
// must not win over them either.
func TestPoolConfigGetsOutputSettings(t *testing.T) {
	t.Setenv("PGTZ", "Asia/Tokyo")
	t.Setenv("PGOPTIONS", "-c DateStyle=SQL,DMY")
	cfg, err := pgxpool.ParseConfig("host=localhost dbname=x user=x TimeZone=Europe/Berlin sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	applyPostgresPoolConfig(cfg)
	requireOutputSettings(t, cfg.ConnConfig.Config.RuntimeParams)
	// "options" is applied by the server before the separate settings, so
	// it may stay: the value in outputSettings overrides it.
	if cfg.ConnConfig.Config.RuntimeParams["options"] == "" {
		t.Errorf("PGOPTIONS was dropped; only the pinned settings must be replaced")
	}
}

// The replication connection is a plain pgconn connection; its walsender
// prints the pgoutput tuple values, so it needs the same settings.
func TestReplicationConfigGetsOutputSettings(t *testing.T) {
	cfg, err := pgconn.ParseConfig("host=localhost dbname=x user=x timezone=Europe/Berlin sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	applyPostgresPgconnConfig(cfg)
	requireOutputSettings(t, cfg.RuntimeParams)
}

// reportedStatus returns the ParameterStatus values that a server reports
// after it applied every output setting.
func reportedStatus() map[string]string {
	status := make(map[string]string)
	for name, reported := range reportedOutputSettings {
		status[reported] = outputSettings[name]
	}
	return status
}

func TestReportedOutputSettingsAreOutputSettings(t *testing.T) {
	for name := range reportedOutputSettings {
		if _, ok := outputSettings[name]; !ok {
			t.Errorf("reported setting %q is not an output setting", name)
		}
	}
}

func TestCheckReportedOutputSettings(t *testing.T) {
	status := reportedStatus()
	lookup := func(name string) string { return status[name] }
	if err := checkReportedOutputSettings(lookup); err != nil {
		t.Fatalf("all settings applied, got error: %v", err)
	}

	// A pooler that drops TimeZone leaves the server default; one that
	// does not forward client_encoding leaves it unreported.
	status["TimeZone"] = "Europe/Berlin"
	delete(status, "client_encoding")
	err := checkReportedOutputSettings(lookup)
	if err == nil {
		t.Fatal("expected an error for a changed and a missing setting")
	}
	for _, part := range []string{`TimeZone is "Europe/Berlin", expected "UTC"`, `client_encoding is "", expected "UTF8"`} {
		if !strings.Contains(err.Error(), part) {
			t.Errorf("error %q does not contain %q", err, part)
		}
	}
}

// The hook set by target_session_attrs must still run, and run first.
func TestValidateOutputSettingsKeepsPreviousHook(t *testing.T) {
	cfg, err := pgconn.ParseConfig("host=localhost dbname=x user=x sslmode=disable target_session_attrs=read-write")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ValidateConnect == nil {
		t.Fatal("target_session_attrs did not set ValidateConnect")
	}
	prevErr := errors.New("previous hook")
	cfg.ValidateConnect = func(context.Context, *pgconn.PgConn) error { return prevErr }
	validateOutputSettings(cfg)
	if err := cfg.ValidateConnect(context.Background(), nil); !errors.Is(err, prevErr) {
		t.Fatalf("got %v, want the error of the previous hook", err)
	}
}

func TestConfigsGetValidateHook(t *testing.T) {
	poolCfg, err := pgxpool.ParseConfig("host=localhost dbname=x user=x sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	applyPostgresPoolConfig(poolCfg)
	if poolCfg.ConnConfig.Config.ValidateConnect == nil {
		t.Error("pool config has no ValidateConnect hook")
	}

	replCfg, err := pgconn.ParseConfig("host=localhost dbname=x user=x sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	applyPostgresPgconnConfig(replCfg)
	if replCfg.ValidateConnect == nil {
		t.Error("replication config has no ValidateConnect hook")
	}
}

func intPtr(v int) *int { return &v }

// TestRuntimeParamsPlannerSettings checks the planner settings in the
// startup packet: enable_seqscan is off unless the config keeps the server
// setting, and max_parallel_workers_per_gather is sent only when the
// config sets it to 0 or more.
func TestRuntimeParamsPlannerSettings(t *testing.T) {
	cases := []struct {
		name         string
		cfg          config.PostgresConfig
		wantSeqscan  string // "" means not sent
		wantParallel string // "" means not sent
	}{
		{"defaults", config.PostgresConfig{}, "off", ""},
		{"server seqscan setting", config.PostgresConfig{KeepServerSeqscan: true}, "", ""},
		{"parallel workers 0", config.PostgresConfig{MaxParallelWorkersPerGather: intPtr(0)}, "off", "0"},
		{"parallel workers 2", config.PostgresConfig{MaxParallelWorkersPerGather: intPtr(2)}, "off", "2"},
		{"negative parallel workers", config.PostgresConfig{MaxParallelWorkersPerGather: intPtr(-1)}, "off", ""},
	}
	for _, tc := range cases {
		params := map[string]string{}
		applyRuntimeParams(params, tc.cfg)
		for _, c := range []struct{ name, want string }{
			{"enable_seqscan", tc.wantSeqscan},
			{"max_parallel_workers_per_gather", tc.wantParallel},
		} {
			got, ok := params[c.name]
			switch {
			case c.want == "" && ok:
				t.Errorf("%s: %s = %q, want it not sent", tc.name, c.name, got)
			case c.want != "" && got != c.want:
				t.Errorf("%s: %s = %q, want %q", tc.name, c.name, got, c.want)
			}
		}
	}
}

// TestClientCheckInterval checks that an unset value means 5000 ms and a
// negative value leaves the server setting.
func TestClientCheckInterval(t *testing.T) {
	cases := []struct {
		name   string
		cfg    *config.Config
		wantMS int
		wantOK bool
	}{
		{"no config", nil, 5000, true},
		{"unset", &config.Config{}, 5000, true},
		{"configured", &config.Config{Postgres: config.PostgresConfig{ClientConnectionCheckInterval: intPtr(1000)}}, 1000, true},
		{"zero", &config.Config{Postgres: config.PostgresConfig{ClientConnectionCheckInterval: intPtr(0)}}, 0, true},
		{"negative leaves the server setting", &config.Config{Postgres: config.PostgresConfig{ClientConnectionCheckInterval: intPtr(-1)}}, -1, false},
	}
	for _, tc := range cases {
		ms, ok := clientCheckInterval(tc.cfg)
		if ms != tc.wantMS || ok != tc.wantOK {
			t.Errorf("%s: got (%d, %v), want (%d, %v)", tc.name, ms, ok, tc.wantMS, tc.wantOK)
		}
	}
}

// The setting must not be in the startup packet: an old server, or a
// server on a platform without the check, would refuse the connection.
func TestCheckIntervalNotInStartupPacket(t *testing.T) {
	params := map[string]string{}
	applyRuntimeParams(params, config.PostgresConfig{ClientConnectionCheckInterval: intPtr(1000)})
	if _, ok := params["client_connection_check_interval"]; ok {
		t.Fatalf("client_connection_check_interval is in the startup parameters")
	}
}

func TestConfigsGetAfterConnectHook(t *testing.T) {
	poolCfg, err := pgxpool.ParseConfig("host=localhost dbname=x user=x sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	applyPostgresPoolConfig(poolCfg)
	if poolCfg.ConnConfig.Config.AfterConnect == nil {
		t.Error("pool config has no AfterConnect hook")
	}

	replCfg, err := pgconn.ParseConfig("host=localhost dbname=x user=x sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	applyPostgresPgconnConfig(replCfg)
	if replCfg.AfterConnect == nil {
		t.Error("replication config has no AfterConnect hook")
	}
}

func TestSetClientCheckIntervalKeepsPreviousHook(t *testing.T) {
	cfg, err := pgconn.ParseConfig("host=localhost dbname=x user=x sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	prevErr := errors.New("previous hook")
	cfg.AfterConnect = func(context.Context, *pgconn.PgConn) error { return prevErr }
	setClientCheckInterval(cfg, 5000)
	if err := cfg.AfterConnect(context.Background(), nil); !errors.Is(err, prevErr) {
		t.Fatalf("got %v, want the error of the previous hook", err)
	}
}

// A value of the connection string must reach pgconn as it is, whatever
// characters it has: libpq rules read an unquoted backslash as an escape and
// an unquoted space as the end of the value.
func TestConnParamKeepsValue(t *testing.T) {
	values := []string{
		`plain`,
		`two words`,
		`C:\certs\ace.crt`,
		`it's`,
		`end with backslash\`,
		`\'mixed\\ 'quotes'`,
		``,
	}
	for _, v := range values {
		connStr := "host=localhost sslmode=disable " + connParam("application_name", v)
		cfg, err := pgconn.ParseConfig(connStr)
		if err != nil {
			t.Errorf("value %q: %v", v, err)
			continue
		}
		if got := cfg.RuntimeParams["application_name"]; got != v {
			t.Errorf("value %q: got %q", v, got)
		}
	}
}

// TestConnectionStringKeepsNodeValues checks that the driver reads the values
// of a node as they are, also with spaces, quotes and backslashes in them.
func TestConnectionStringKeepsNodeValues(t *testing.T) {
	prev := config.Get()
	t.Cleanup(func() { config.Set(prev) })
	config.Set(&config.Config{Postgres: config.PostgresConfig{ApplicationName: "ace check"}})

	node := types.Node{Host: "localhost", Port: "5433",
		Database: types.Database{DBName: "my db", DBUser: "o'user", DBPassword: `p a\ss'w\\d`}}
	cfg, err := pgconn.ParseConfig(toConnectionString(node))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Host != "localhost" || cfg.Port != 5433 {
		t.Errorf("host %q port %d", cfg.Host, cfg.Port)
	}
	if cfg.User != "o'user" {
		t.Errorf("user %q", cfg.User)
	}
	if cfg.Password != `p a\ss'w\\d` {
		t.Errorf("password %q", cfg.Password)
	}
	if cfg.Database != "my db" {
		t.Errorf("dbname %q", cfg.Database)
	}
	if got := cfg.RuntimeParams["application_name"]; got != "ace check" {
		t.Errorf("application_name %q", got)
	}
}

// TestConnectionStringLogHidesPassword checks that the debug message about
// the connection has its parameters but not the password.
func TestConnectionStringLogHidesPassword(t *testing.T) {
	var buf bytes.Buffer
	level := logger.Log.GetLevel()
	logger.Log.SetOutput(&buf)
	logger.SetLevel(log.DebugLevel)
	t.Cleanup(func() {
		logger.SetLevel(level)
		logger.SetOutput(os.Stderr)
	})

	node := types.Node{Host: "localhost", Database: types.Database{DBName: "db", DBUser: "ace"}}
	toConnectionString(node)
	if got := buf.String(); !strings.Contains(got, "password set: false") {
		t.Errorf("no password: %q", got)
	}

	buf.Reset()
	node.DBPassword = "topsecret"
	connStr := toConnectionString(node)
	if !strings.Contains(connStr, "topsecret") {
		t.Errorf("the connection string has no password: %q", connStr)
	}
	got := buf.String()
	if strings.Contains(got, "topsecret") {
		t.Errorf("the password is in the log: %q", got)
	}
	for _, want := range []string{"host='localhost'", "user='ace'", "dbname='db'", "password set: true"} {
		if !strings.Contains(got, want) {
			t.Errorf("no %q in the log: %q", want, got)
		}
	}
}

// TestApplyApplicationName checks that a name in the options takes the
// place of the application_name of the configuration.
func TestApplyApplicationName(t *testing.T) {
	cfg, err := pgxpool.ParseConfig("host=localhost dbname=x application_name=ACE")
	if err != nil {
		t.Fatal(err)
	}
	applyPostgresPoolConfig(cfg)
	applyApplicationName(cfg, ConnectionOptions{})
	if got := cfg.ConnConfig.RuntimeParams["application_name"]; got != "ACE" {
		t.Fatalf("without a name in the options: application_name = %q, want ACE", got)
	}
	applyApplicationName(cfg, ConnectionOptions{ApplicationName: "ace mtree update 1f2e3d4c"})
	if got := cfg.ConnConfig.RuntimeParams["application_name"]; got != "ace mtree update 1f2e3d4c" {
		t.Fatalf("application_name = %q, want the name of the options", got)
	}
	if _, ok := cfg.ConnConfig.RuntimeParams["idle_session_timeout"]; ok {
		t.Fatalf("idle_session_timeout must not be a startup parameter")
	}
	applyIdleSessionTimeout(cfg, ConnectionOptions{})
	if cfg.AfterConnect != nil {
		t.Fatalf("a pool without NoIdleSessionTimeout has a hook")
	}
	applyIdleSessionTimeout(cfg, ConnectionOptions{NoIdleSessionTimeout: true})
	if cfg.AfterConnect == nil {
		t.Fatalf("a pool with NoIdleSessionTimeout has no hook")
	}
}
