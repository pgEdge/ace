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

package blockmap

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/internal/consistency/claim"
	auth "github.com/pgedge/ace/internal/infra/db"
	utils "github.com/pgedge/ace/pkg/common"
)

// The commands of blockmap show the command and what it works with in the
// application_name of all their sessions: "ace bmap <command> <claim>
// <tag>", with the claims of package claim. A command first shows its claim
// and then looks for the sessions of other blockmap commands, so of two
// commands that start at the same time at least one sees the other. A
// session of blockmap teardown is in the way of every other command.

// claimCommands is the first word of the commands of blockmap in the
// application_name of their sessions. It is the short name of the command
// group, so that the longest application_name, of teardown-table with the
// largest OID, stays below the 63 bytes that PostgreSQL keeps.
const claimCommands = "bmap"

// claimClearTimeout bounds the clearing of the claims of the sessions of a
// pool before the pool is closed.
const claimClearTimeout = 5 * time.Second

// tag returns the tag of the sessions of the task.
func (t *Task) tag() string {
	if t.sessionTag == "" {
		t.sessionTag = claim.NewTag()
	}
	return t.sessionTag
}

// sessionName returns the application_name of the sessions of the command
// of the task with the claim c.
func (t *Task) sessionName(c claim.Claim) string {
	return claim.Name(claimCommands+" "+t.command, c, t.tag())
}

// openPool opens a pool to the node nodeInfo whose sessions show the claim
// c. The pool and the server keep its sessions for the whole run, so that
// the claim does not go away while the command runs.
func (t *Task) openPool(nodeInfo map[string]any, c claim.Claim) (*pgxpool.Pool, error) {
	return auth.GetClusterNodeConnection(t.Ctx, nodeInfo, auth.ConnectionOptions{
		PoolSize:             t.poolSize,
		KeepOpen:             true,
		NoIdleSessionTimeout: true,
		ApplicationName:      t.sessionName(c),
	})
}

// closePool clears the claims of the idle sessions of pool and closes it.
// The server can show a closed session for a short time, and another
// command must not see the claim of a command that has ended.
func closePool(pool *pgxpool.Pool) {
	ctx, cancel := context.WithTimeout(context.Background(), claimClearTimeout)
	defer cancel()
	for _, c := range pool.AcquireAllIdle(ctx) {
		_ = claim.Clear(ctx, c)
		c.Release()
	}
	pool.Close()
}

// checkClaims returns a utils.TableBusyError for the first node where a
// session of another blockmap command is in the way of the command of the
// task: a session of blockmap teardown, or one for which inWay is true.
// table names the table of the command, or is empty.
func (t *Task) checkClaims(nodes []*nodeState, table string, inWay func(claim.Session) bool) error {
	for _, n := range nodes {
		others, err := claim.Others(t.Ctx, n.pool, claimCommands, t.tag())
		if err != nil {
			return fmt.Errorf("node %s: %w", n.name, err)
		}
		for _, s := range others {
			if s.Command == claimCommands+" teardown" || inWay(s) {
				return &utils.TableBusyError{Node: n.name, Table: table, Holder: s.Holder()}
			}
		}
	}
	return nil
}

// showClaim makes every session of the command on node n show the claim c.
// It closes the pool of the node and opens it again with c in the
// application_name, with one session open, so the number of sessions does
// not grow.
func (t *Task) showClaim(n *nodeState, c claim.Claim) error {
	closePool(n.pool)
	pool, err := t.openPool(n.info, c)
	if err != nil {
		return fmt.Errorf("failed to get connection pool for node %s: %w", n.name, err)
	}
	n.pool = pool
	if err := pool.Ping(t.Ctx); err != nil {
		return fmt.Errorf("node %s: %w", n.name, err)
	}
	return nil
}

// claimTable shows on every node where the table q exists a claim of q,
// for reading only if read. It returns a utils.TableBusyError if a session
// of another command claims q on a node and one of the two can change it,
// or, if withAll, claims every table of blockmap there.
func (t *Task) claimTable(nodes []*nodeState, q string, read, withAll bool) error {
	schema, table, err := splitTableName(q)
	if err != nil {
		return err
	}
	own := make(map[string]claim.Claim, len(nodes))
	for _, n := range nodes {
		oid, found, err := queries.TableOID(t.Ctx, n.pool, schema, table)
		if err != nil {
			return fmt.Errorf("node %s: %w", n.name, err)
		}
		if !found {
			continue
		}
		own[n.name] = claim.Claim{OID: oid, Read: read}
		if err := t.showClaim(n, own[n.name]); err != nil {
			return err
		}
	}
	for _, n := range nodes {
		c := own[n.name]
		err := t.checkClaims([]*nodeState{n}, q, func(s claim.Session) bool {
			return c.SameTable(s.Claim) || (withAll && s.Claim.All)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// claimAll shows on every node a claim of every table of blockmap. It
// returns a utils.TableBusyError if blockmap teardown-table runs on a node.
func (t *Task) claimAll(nodes []*nodeState) error {
	for _, n := range nodes {
		if err := t.showClaim(n, claim.Claim{All: true}); err != nil {
			return err
		}
	}
	return t.checkClaims(nodes, "", func(s claim.Session) bool {
		return s.Command == claimCommands+" teardown-table"
	})
}
