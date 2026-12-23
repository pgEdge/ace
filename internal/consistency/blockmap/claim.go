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
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/internal/consistency/claim"
	auth "github.com/pgedge/ace/internal/infra/db"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/logger"
	"github.com/pgedge/ace/pkg/types"
)

// The commands of blockmap show what they do in the application_name of
// all their sessions: "ace bmap <command> <claim> <tag>". The claim is a
// set of letters, or "-" for none:
//
//	x  exclusive work with blockmap on the node: init, teardown,
//	   teardown-table;
//	s  the stream: reading the slot of blockmap with the block lists that
//	   the reader knows;
//	b  a build runs;
//	u  an update runs, or a build replaces a block list that already exists.
//
// Two sessions conflict when one of them has x, or when they have a common
// letter. A session of blockmap whose application_name has another form
// conflicts with every session, as x does.
//
// A command first shows a new claim and then reads pg_stat_activity, so of
// two commands that add a letter at the same time at least one sees the
// other. The read must be outside a transaction: in a transaction the
// server keeps the content of pg_stat_activity from the first read, and a
// claim shown later stays unseen. The claim is in the pool settings of the
// node, so a connection that the pool opens again shows it too.
//
// A command checks its whole claim once, when it starts. When it adds a
// letter later, only a session that shows the same letter is in its way: a
// command that shows a conflicting claim after the first check sees this
// command and stops, so it must not stop this command too.

// claimCommands is the first word of the commands of blockmap in the
// application_name of their sessions. It is the short name of the command
// group, so that the longest application_name stays below the 63 bytes that
// PostgreSQL keeps.
const claimCommands = "bmap"

// Letters of a claim.
const (
	letterExclusive = 'x'
	letterStream    = 's'
	letterBuild     = 'b'
	letterUpdate    = 'u'
)

// claimLetters are the letters of a claim, in the order of its text. One
// fixed order gives equal claims equal text.
const claimLetters = "bsux"

// claimClearTimeout bounds the clearing of the claims of the sessions of a
// pool before the pool is closed.
const claimClearTimeout = 5 * time.Second

// claimRetryEvery is the pause between two tries of a command that waits
// for another blockmap command. No result depends on its value.
const claimRetryEvery = 5 * time.Second

// claimSet is a claim: a set of letters kept in one fixed order, so that
// two claims compare with ==.
type claimSet string

// String returns the claim as the application_name shows it.
func (c claimSet) String() string {
	if c == "" {
		return "-"
	}
	return string(c)
}

// has reports whether c has the letter l.
func (c claimSet) has(l byte) bool {
	return strings.IndexByte(string(c), l) >= 0
}

// with returns c with the letter l.
func (c claimSet) with(l byte) claimSet {
	return makeClaim(string(c) + string(l))
}

// without returns c without the letter l.
func (c claimSet) without(l byte) claimSet {
	return claimSet(strings.ReplaceAll(string(c), string(l), ""))
}

// makeClaim returns the claim with the letters of s, in the fixed order of
// a claim. It drops unknown and repeated letters.
func makeClaim(s string) claimSet {
	var b strings.Builder
	for i := 0; i < len(claimLetters); i++ {
		if strings.IndexByte(s, claimLetters[i]) >= 0 {
			b.WriteByte(claimLetters[i])
		}
	}
	return claimSet(b.String())
}

// parseClaim reads a claim from its text. It returns false for an empty
// text or a text with an unknown or repeated letter.
func parseClaim(s string) (claimSet, bool) {
	if s == "-" {
		return "", true
	}
	if s == "" {
		return "", false
	}
	for i := 0; i < len(s); i++ {
		if strings.IndexByte(claimLetters, s[i]) < 0 || strings.IndexByte(s[:i], s[i]) >= 0 {
			return "", false
		}
	}
	return makeClaim(s), true
}

// conflicts reports whether two claims conflict.
func conflicts(a, b claimSet) bool {
	return a.has(letterExclusive) || b.has(letterExclusive) || shares(a, b)
}

// shares reports whether two claims have a common letter.
func shares(a, b claimSet) bool {
	return strings.ContainsAny(string(a), string(b))
}

// otherSession is a session of a blockmap command that pg_stat_activity
// shows.
type otherSession struct {
	queries.ClaimSession
	command string
	claim   claimSet
	tag     string
}

// parseSession reads the command, the claim and the tag of a session of
// blockmap from its application_name. A session whose application_name has
// another form gets the claim x and no tag: a command of another ACE
// version that this code cannot read must stop the command, not run next
// to it.
func parseSession(s queries.ClaimSession) otherSession {
	words := strings.Fields(strings.TrimPrefix(s.AppName, claim.Prefix+claimCommands+" "))
	o := otherSession{ClaimSession: s, claim: claimSet(letterExclusive)}
	if len(words) > 0 {
		o.command = words[0]
	}
	if len(words) == 3 {
		if c, ok := parseClaim(words[1]); ok {
			o.claim, o.tag = c, words[2]
		}
	}
	return o
}

// holder describes the command of s for the error of a busy table and for
// the log.
func (s otherSession) holder() *types.TableHolder {
	return &types.TableHolder{
		Command:    "blockmap " + s.command,
		Host:       s.ClientAddr,
		StartedAt:  s.BackendStart,
		BackendPID: s.PID,
	}
}

// tag returns the tag of the sessions of the task.
func (t *Task) tag() string {
	if t.sessionTag == "" {
		t.sessionTag = claim.NewTag()
	}
	return t.sessionTag
}

// sessionName returns the application_name of the sessions of the command
// of the task with the claim c.
func (t *Task) sessionName(c claimSet) string {
	return claim.Prefix + claimCommands + " " + t.command + " " + c.String() + " " + t.tag()
}

// openPool opens a pool to the node nodeInfo whose sessions show the claim
// c. The pool and the server keep its sessions for the whole run, so that
// the claim does not go away while the command runs.
func (t *Task) openPool(nodeInfo map[string]any, c claimSet) (*pgxpool.Pool, error) {
	return auth.GetClusterNodeConnection(t.Ctx, nodeInfo, auth.ConnectionOptions{
		PoolSize:             t.poolSize,
		KeepOpen:             true,
		NoIdleSessionTimeout: true,
		ApplicationName:      t.sessionName(c),
		// The commands that change the structure are the ones that run
		// DDL.
		SpockDDLOff: t.changesStructure(),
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

// setClaim makes the sessions of the command on node n show the claim c. It
// opens a new pool with c and one session in it before it closes the old
// pool, so the node never has a moment without a session of the command.
// Every copy of the old pool is closed after the call.
func (t *Task) setClaim(n *nodeState, c claimSet) error {
	if n.pool != nil && n.claim == c {
		return nil
	}
	pool, err := t.openPool(n.info, c)
	if err != nil {
		return fmt.Errorf("failed to get connection pool for node %s: %w", n.name, err)
	}
	if err := pool.Ping(t.Ctx); err != nil {
		pool.Close()
		return fmt.Errorf("node %s: %w", n.name, err)
	}
	if n.pool != nil {
		closePool(n.pool)
	}
	n.pool, n.claim = pool, c
	return nil
}

// conflictOn returns a session of another blockmap command on node n whose
// claim conflicts with c, or nil.
func (t *Task) conflictOn(n *nodeState, c claimSet) (*otherSession, error) {
	return t.sessionOn(n, func(o claimSet) bool { return conflicts(c, o) })
}

// sharerOn returns a session of another blockmap command on node n whose
// claim has a letter of c, or nil.
func (t *Task) sharerOn(n *nodeState, c claimSet) (*otherSession, error) {
	return t.sessionOn(n, func(o claimSet) bool { return shares(c, o) })
}

// sessionOn returns a session of another blockmap command on node n whose
// claim gives true with match, or nil. The sessions of the command itself,
// known by its tag, do not count.
func (t *Task) sessionOn(n *nodeState, match func(claimSet) bool) (*otherSession, error) {
	all, err := queries.ListClaimSessions(t.Ctx, n.pool, claim.Prefix+claimCommands+" ")
	if err != nil {
		return nil, fmt.Errorf("node %s: %w", n.name, err)
	}
	for _, s := range all {
		o := parseSession(s)
		if o.tag == t.tag() {
			continue
		}
		if match(o.claim) {
			return &o, nil
		}
	}
	return nil, nil
}

// checkConflicts returns a utils.TableBusyError for the first node where a
// session of another blockmap command conflicts with the claim of the
// command on that node. table names the table of the command, or is empty.
func (t *Task) checkConflicts(nodes []*nodeState, table string) error {
	for _, n := range nodes {
		o, err := t.conflictOn(n, n.claim)
		if err != nil {
			return err
		}
		if o != nil {
			return &utils.TableBusyError{Node: n.name, Table: table, Holder: o.holder()}
		}
	}
	return nil
}

// claimNodes shows the claim c on every node and then returns a
// utils.TableBusyError for the first node where a session of another
// blockmap command conflicts with c.
func (t *Task) claimNodes(nodes []*nodeState, c claimSet, table string) error {
	for _, n := range nodes {
		if err := t.setClaim(n, c); err != nil {
			return err
		}
	}
	return t.checkConflicts(nodes, table)
}

// addClaim adds the letters of c to the claim of the command on every node,
// and then returns a utils.TableBusyError for the first node where a session
// of another blockmap command shows one of these letters. The rest of the
// claim is not checked again: a command that started after the first check
// sees the rest of the claim and stops.
func (t *Task) addClaim(nodes []*nodeState, c claimSet, table string) error {
	for _, n := range nodes {
		if err := t.setClaim(n, makeClaim(string(n.claim)+string(c))); err != nil {
			return err
		}
	}
	for _, n := range nodes {
		o, err := t.sharerOn(n, c)
		if err != nil {
			return err
		}
		if o != nil {
			return &utils.TableBusyError{Node: n.name, Table: table, Holder: o.holder()}
		}
	}
	return nil
}

// takeStream adds s to the claim of the command on node n and reports
// whether the command shows s now. Only a session of another blockmap
// command with s is in the way. If there is one, takeStream returns false,
// or, with wait, writes this to the log and tries again after a short pause
// until it takes s, the context of the task ends or the wait limit is over.
func (t *Task) takeStream(n *nodeState, wait bool) (bool, error) {
	for {
		o, err := t.tryStream(n)
		if err != nil || o == nil {
			return err == nil, err
		}
		if !wait {
			return false, nil
		}
		logger.Info("node %s: %s reads slot %s; waiting until it ends", n.name, o.holder(), n.slot)
		if err := t.pauseWait(n, fmt.Sprint(o.holder())); err != nil {
			return false, err
		}
	}
}

// checkSlotWait returns an error if SlotWait is negative. Zero means no
// limit, and a negative value would also turn the limit off, with no
// message.
func (t *Task) checkSlotWait() error {
	if t.SlotWait < 0 {
		return fmt.Errorf("the slot wait must not be negative; 0 means no limit")
	}
	return nil
}

// pauseWait pauses a command that waits for the slot of blockmap on node n
// before its next try. It returns an error when the context of the task
// ends, or when the command has waited SlotWait since its first failed try:
// while it waits, the command can keep WAL and old rows on the nodes.
func (t *Task) pauseWait(n *nodeState, holder string) error {
	pause := claimRetryEvery
	if t.SlotWait > 0 {
		if t.waitStarted.IsZero() {
			t.waitStarted = time.Now()
		}
		left := t.SlotWait - time.Since(t.waitStarted)
		if left <= 0 {
			return fmt.Errorf("node %s: %s still uses slot %s after a wait of %s (--slot-wait)",
				n.name, holder, n.slot, t.SlotWait)
		}
		pause = min(pause, left)
	}
	select {
	case <-t.Ctx.Done():
		return t.Ctx.Err()
	case <-time.After(pause):
	}
	return nil
}

// tryStream makes one try to add s to the claim of the command on node n. It
// returns a session of another blockmap command with s, or nil if the
// command shows s now. It adds s only when it sees no such session, so a
// command that waits does not add and remove s on each try. After it adds
// s, it looks again, because another command can add s at the same moment,
// and removes s if it finds one. Two commands that add s at the same moment
// can both remove it; a command that waits then tries again.
func (t *Task) tryStream(n *nodeState) (*otherSession, error) {
	stream := claimSet(letterStream)
	if o, err := t.sharerOn(n, stream); err != nil || o != nil {
		return o, err
	}
	if err := t.setClaim(n, n.claim.with(letterStream)); err != nil {
		return nil, err
	}
	o, err := t.sharerOn(n, stream)
	if err != nil || o == nil {
		return o, err
	}
	return o, t.dropStream(n)
}

// dropStream removes s from the claim of the command on node n.
func (t *Task) dropStream(n *nodeState) error {
	return t.setClaim(n, n.claim.without(letterStream))
}

// sortedByName returns the nodes in the order of their names.
func sortedByName(nodes []*nodeState) []*nodeState {
	out := slices.Clone(nodes)
	slices.SortFunc(out, func(a, b *nodeState) int { return strings.Compare(a.name, b.name) })
	return out
}
