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
	"context"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TestSettingsDenied checks the privilege check of TurnOffSpockDDL as a
// role that is not a superuser. log_statement may be set only by a
// superuser or with a grant, work_mem by any user, and the server does not
// know the third name.
func TestSettingsDenied(t *testing.T) {
	dsn := os.Getenv("ACE_TEST_DSN")
	if dsn == "" {
		t.Skip("ACE_TEST_DSN is not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	var v15 bool
	if err := tx.QueryRow(ctx, `SELECT current_setting('server_version_num')::int >= 150000`).Scan(&v15); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		`CREATE ROLE ace_spock_ddl_test NOLOGIN NOSUPERUSER`,
		`SET LOCAL ROLE ace_spock_ddl_test`,
	} {
		if _, err := tx.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}

	names := []string{"log_statement", "work_mem", "ace_no_such.setting"}
	denied, found, err := settingsDenied(ctx, tx, names)
	if err != nil {
		t.Fatal(err)
	}
	if !found || !reflect.DeepEqual(denied, []string{"log_statement"}) {
		t.Fatalf("got denied %v, found %v; want [log_statement], true", denied, found)
	}

	denied, found, err = settingsDenied(ctx, tx, []string{"ace_no_such.setting"})
	if err != nil || found || len(denied) != 0 {
		t.Fatalf("unknown setting: got denied %v, found %v, err %v; want nothing", denied, found, err)
	}

	if !v15 {
		return
	}
	for _, sql := range []string{
		`RESET ROLE`,
		`GRANT SET ON PARAMETER log_statement TO ace_spock_ddl_test`,
		`SET LOCAL ROLE ace_spock_ddl_test`,
	} {
		if _, err := tx.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	denied, _, err = settingsDenied(ctx, tx, names)
	if err != nil || len(denied) != 0 {
		t.Fatalf("after the grant: got denied %v, err %v; want none", denied, err)
	}
}

// TestTurnOffSpockDDL checks that TurnOffSpockDDL sets the Spock settings
// to off, for the transaction or for the session, when Spock is loaded.
// Without Spock it must change nothing: a placeholder that the session set
// keeps its value, because the server does not list placeholders in
// pg_settings.
func TestTurnOffSpockDDL(t *testing.T) {
	dsn := os.Getenv("ACE_TEST_DSN")
	if dsn == "" {
		t.Skip("ACE_TEST_DSN is not set")
	}
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close(context.Background()) })

	var hasSpock bool
	if err := conn.QueryRow(ctx,
		`SELECT EXISTS (SELECT FROM pg_settings WHERE name = 'spock.enable_ddl_replication')`).Scan(&hasSpock); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `SELECT set_config($1, 'on', false), set_config($2, 'on', false)`,
		spockDDLSettings[0], spockDDLSettings[1]); err != nil {
		t.Fatal(err)
	}
	if !hasSpock {
		if err := TurnOffSpockDDL(ctx, conn, false); err != nil {
			t.Fatalf("without Spock: %v", err)
		}
		checkSpockDDL(t, ctx, conn, "on")
		return
	}

	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := TurnOffSpockDDL(ctx, tx, true); err != nil {
		t.Fatal(err)
	}
	checkSpockDDL(t, ctx, conn, "off")
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	// The local value ends with the transaction.
	checkSpockDDL(t, ctx, conn, "on")

	if err := TurnOffSpockDDL(ctx, conn, false); err != nil {
		t.Fatal(err)
	}
	checkSpockDDL(t, ctx, conn, "off")
}

func checkSpockDDL(t *testing.T, ctx context.Context, conn *pgx.Conn, want string) {
	t.Helper()
	for _, name := range spockDDLSettings {
		var got string
		if err := conn.QueryRow(ctx, `SELECT current_setting($1)`, name).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Errorf("%s is %q, want %q", name, got, want)
		}
	}
}

func TestSpockDDLPrivilegeError(t *testing.T) {
	msg := spockDDLPrivilegeError([]string{"spock.enable_ddl_replication", "spock.include_ddl_repset"}).Error()
	if !strings.Contains(msg, "GRANT SET ON PARAMETER spock.enable_ddl_replication, spock.include_ddl_repset TO") {
		t.Errorf("the error does not name the grant: %s", msg)
	}
}
