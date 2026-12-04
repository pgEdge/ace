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

// Package claim lets an ACE command show which table it works with, so that
// another ACE process does not work with the same table at the same time.
//
// A command keeps one connection on each node for its whole run and shows
// its claim in the application_name of that connection: "ace <command>
// <claim> <tag>", for example "ace mtree update w16384
// 1f2e3d4c5b6a79880a1b2c3d". The claim is "-" for no table, or a mode and a
// target. The mode is "w" on a node where the command can change the table
// and "r" on a node where it only reads it. The target is the OID of the
// table on the node, "*" for a set of tables that the command defines, or
// the OID and "*" for both. The tag is the same for all sessions of one run
// and differs between runs.
//
// A command sets its claim first and then looks in pg_stat_activity for the
// sessions of other commands. Two commands that start at the same time both
// set their claims before they look, so at least one of them sees the other.
// No object in the database stores a claim: it ends with its session, also
// when the process of ACE dies. A command clears its claim before it closes
// the connection, because the server can show a closed session for a short
// time.
//
// A claim needs a server session that stays with the connection of the
// command: a direct connection or a pooler in session mode. A pooler in
// transaction mode can run the next query of the command on another server
// session, so the claim can show on a session of another client or go away
// while the command runs.
package claim

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"

	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/pkg/types"
)

// Prefix starts the application_name of every session that shows a claim.
const Prefix = "ace "

// Claim is what a session takes on a node. The zero Claim takes nothing.
type Claim struct {
	// OID is the OID of the table on the node, or 0.
	OID uint32
	// All is true if the claim also covers a set of tables that the command
	// defines, for example every table that the CDC of mtree tracks.
	All bool
	// Read is true if the command only reads the table on the node.
	Read bool
}

// None reports whether c takes nothing.
func (c Claim) None() bool {
	return c.OID == 0 && !c.All
}

// String returns the claim as the application_name shows it.
func (c Claim) String() string {
	if c.None() {
		return "-"
	}
	s := "w"
	if c.Read {
		s = "r"
	}
	if c.OID != 0 {
		s += strconv.FormatUint(uint64(c.OID), 10)
	}
	if c.All {
		s += "*"
	}
	return s
}

// Parse reads a claim from its text. It returns false for a text of another
// form.
func Parse(s string) (Claim, bool) {
	if s == "-" {
		return Claim{}, true
	}
	var c Claim
	switch {
	case strings.HasPrefix(s, "w"):
	case strings.HasPrefix(s, "r"):
		c.Read = true
	default:
		return Claim{}, false
	}
	s = s[1:]
	if rest, ok := strings.CutSuffix(s, "*"); ok {
		c.All = true
		s = rest
		if s == "" {
			return c, true
		}
	}
	oid, err := strconv.ParseUint(s, 10, 32)
	if err != nil || oid == 0 {
		return Claim{}, false
	}
	c.OID = uint32(oid)
	return c, true
}

// SameTable reports whether c and o take the same table and at least one of
// them can change it. It does not look at the set of tables of a claim with
// All: only the command knows that set.
func (c Claim) SameTable(o Claim) bool {
	return c.OID != 0 && c.OID == o.OID && !(c.Read && o.Read)
}

// Session is a session that shows a claim.
type Session struct {
	queries.ClaimSession
	// Command is the command of the session, for example "mtree update".
	Command string
	Claim   Claim
	Tag     string
	// Valid is false if the application_name has another form. Such a
	// session claims nothing, and Command holds at most the first two
	// words after Prefix.
	Valid bool
}

// ParseSession reads the command, the claim and the tag of a session from
// its application_name.
func ParseSession(s queries.ClaimSession) Session {
	words := strings.Fields(strings.TrimPrefix(s.AppName, Prefix))
	out := Session{ClaimSession: s}
	if len(words) >= 3 {
		if c, ok := Parse(words[len(words)-2]); ok {
			out.Command = strings.Join(words[:len(words)-2], " ")
			out.Claim = c
			out.Tag = words[len(words)-1]
			out.Valid = true
			return out
		}
	}
	out.Command = strings.Join(words[:min(len(words), 2)], " ")
	return out
}

// Holder describes the command of the session for the error of a busy
// table.
func (s Session) Holder() *types.TableHolder {
	return &types.TableHolder{
		Command:    s.Command,
		Host:       s.ClientAddr,
		StartedAt:  s.BackendStart,
		BackendPID: s.PID,
	}
}

// NewTag returns a new tag for a run: 12 random bytes as hex digits. With
// it, the longest application_name of a claim stays below the 63 bytes that
// PostgreSQL keeps.
func NewTag() string {
	b := make([]byte, 12)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// Name returns the application_name of a session of command with the claim
// c and the tag of its run.
func Name(command string, c Claim, tag string) string {
	return Prefix + command + " " + c.String() + " " + tag
}

// KeepSession turns off idle_session_timeout in the session of db. The
// connection that shows a claim can be idle for a long time, and the server
// must not end the session for that: the claim ends with it.
func KeepSession(ctx context.Context, db queries.DBQuerier) error {
	if _, err := db.Exec(ctx, "SET idle_session_timeout = 0"); err != nil {
		return fmt.Errorf("failed to turn off idle_session_timeout for the connection of the claim: %w", err)
	}
	return nil
}

// Set shows the claim c of command in the session of db.
func Set(ctx context.Context, db queries.DBQuerier, command string, c Claim, tag string) error {
	return queries.SetApplicationName(ctx, db, Name(command, c, tag))
}

// Clear ends the claim in the session of db.
func Clear(ctx context.Context, db queries.DBQuerier) error {
	return queries.SetApplicationName(ctx, db, "")
}

// Others returns the sessions in the database of db whose command starts
// with the words of command, for example every "mtree" command, except the
// sessions of the run with the tag tag.
func Others(ctx context.Context, db queries.DBQuerier, command, tag string) ([]Session, error) {
	all, err := queries.ListClaimSessions(ctx, db, Prefix+command+" ")
	if err != nil {
		return nil, err
	}
	var out []Session
	for _, s := range all {
		ps := ParseSession(s)
		if ps.Valid && ps.Tag == tag {
			continue
		}
		out = append(out, ps)
	}
	return out, nil
}
