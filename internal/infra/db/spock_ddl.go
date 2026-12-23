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
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// spockDDLSettings keep Spock from replicating the DDL of ACE and from
// adding the tables of ACE to a replication set. All DDL of ACE is meant
// for one node: it touches only the schema of ACE and its publications,
// never objects of the user. Replicated, it races with the same DDL on the
// other nodes (CREATE OR REPLACE FUNCTION on pg_proc), and a DROP and
// CREATE PUBLICATION on one node can reach the pgoutput stream of another
// node and fail there with 42704 "publication does not exist".
var spockDDLSettings = []string{"spock.enable_ddl_replication", "spock.include_ddl_repset"}

// spockDDLQuerier is a connection or a transaction.
type spockDDLQuerier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// TurnOffSpockDDL sets the Spock DDL settings to off in the session of db,
// or only until the end of the transaction if local is true. Call it before
// the first DDL statement.
//
// On a node without Spock it does nothing: the settings do not exist there.
// If the current role may not set one of them, it returns an error that
// names the missing grant and sets nothing, so the caller does not run the
// DDL with Spock replicating it.
func TurnOffSpockDDL(ctx context.Context, db spockDDLQuerier, local bool) error {
	denied, found, err := settingsDenied(ctx, db, spockDDLSettings)
	if err != nil {
		return fmt.Errorf("failed to check the privileges on the Spock DDL settings: %w", err)
	}
	if !found {
		return nil
	}
	if len(denied) > 0 {
		return spockDDLPrivilegeError(denied)
	}
	if _, err := db.Exec(ctx, "SELECT set_config($1, 'off', $3), set_config($2, 'off', $3)",
		spockDDLSettings[0], spockDDLSettings[1], local); err != nil {
		return fmt.Errorf("failed to turn off Spock DDL replication: %w", err)
	}
	return nil
}

// settingsDenied returns the settings of names that the current role may
// not set, and whether the server knows any of them. The server knows the
// Spock settings when Spock is loaded.
//
// A setting that Spock defines as settable by any user (context "user")
// needs no privilege. has_parameter_privilege does not look at the context:
// it is false for such a setting unless it was granted, so it is asked only
// for the other settings. It exists from PostgreSQL 15; before that, only a
// superuser may set such a setting.
func settingsDenied(ctx context.Context, db spockDDLQuerier, names []string) (denied []string, found bool, err error) {
	rows, err := db.Query(ctx, `
SELECT s.name, s.context = 'user', r.rolsuper,
       current_setting('server_version_num')::int >= 150000
FROM pg_settings s, pg_roles r
WHERE s.name = ANY($1) AND r.rolname = current_user
ORDER BY s.name`, names)
	if err != nil {
		return nil, false, err
	}
	var check []string
	for rows.Next() {
		var name string
		var userSet, super, paramACL bool
		if err := rows.Scan(&name, &userSet, &super, &paramACL); err != nil {
			rows.Close()
			return nil, false, err
		}
		found = true
		switch {
		case userSet || super:
		case paramACL:
			check = append(check, name)
		default:
			denied = append(denied, name)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	if len(check) > 0 {
		r, err := db.Query(ctx, `
SELECT n FROM unnest($1::text[]) n
WHERE NOT has_parameter_privilege(n, 'SET')
ORDER BY n`, check)
		if err != nil {
			return nil, false, err
		}
		more, err := pgx.CollectRows(r, pgx.RowTo[string])
		if err != nil {
			return nil, false, err
		}
		denied = append(denied, more...)
	}
	return denied, found, nil
}

// spockDDLPrivilegeError names the settings of denied and the grant that
// lets ACE set them.
func spockDDLPrivilegeError(denied []string) error {
	return fmt.Errorf("the role of ACE may not set %s, which keep Spock from replicating the DDL of ACE; "+
		"the DDL was not run. HINT: as a superuser, run GRANT SET ON PARAMETER %s TO <role of ACE> (PostgreSQL 15 and later)",
		strings.Join(denied, " and "), strings.Join(denied, ", "))
}

// applySpockDDLOff wraps the AfterConnect hook of cfg so that every new
// session of a pool with opts.SpockDDLOff turns off Spock DDL replication.
// A hook that is already set, such as SET ROLE, is called first, so the
// check is made for the role that runs the DDL.
func applySpockDDLOff(cfg *pgxpool.Config, opts ConnectionOptions) {
	if cfg == nil || !opts.SpockDDLOff {
		return
	}
	prev := cfg.AfterConnect
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		if prev != nil {
			if err := prev(ctx, conn); err != nil {
				return err
			}
		}
		return TurnOffSpockDDL(ctx, conn, false)
	}
}
