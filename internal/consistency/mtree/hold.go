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

package mtree

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/db/queries"
	auth "github.com/pgedge/ace/internal/infra/db"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/logger"
	"github.com/pgedge/ace/pkg/types"
)

// ErrInvalidTask means that the options of an mtree task are not valid.
var ErrInvalidTask = errors.New("invalid mtree task")

// command is an mtree command that takes tables.
type command int

const (
	cmdBuild command = iota + 1
	cmdUpdate
	cmdDiff
	cmdTeardownTable
	cmdTeardown
	cmdListen
)

// String returns the name of the command as the user types it.
func (c command) String() string {
	switch c {
	case cmdBuild:
		return "mtree build"
	case cmdUpdate:
		return "mtree update"
	case cmdDiff:
		return "mtree table-diff"
	case cmdTeardownTable:
		return "mtree teardown-table"
	case cmdTeardown:
		return "mtree teardown"
	case cmdListen:
		return "mtree listen"
	}
	return "mtree"
}

// commandOfMode returns the command of the mode of a task.
func commandOfMode(mode string) (command, error) {
	switch mode {
	case "build":
		return cmdBuild, nil
	case "update":
		return cmdUpdate, nil
	case "diff":
		return cmdDiff, nil
	case "teardown-table":
		return cmdTeardownTable, nil
	case "teardown":
		return cmdTeardown, nil
	case "listen":
		return cmdListen, nil
	}
	return 0, fmt.Errorf("mtree mode %q does not take tables", mode)
}

// A command shows which tables it takes in the application_name of the
// connection that it keeps on a node: "ace mtree <command> <claim> <tag>".
// The claim is "-" for no table, the OID of the table of the command, "*"
// for every table that CDC tracks, or the OID and "*" for both. The tag is
// the same for all sessions of a task and differs between tasks.
type claim struct {
	oid uint32
	all bool
}

// String returns the claim as the application_name shows it.
func (c claim) String() string {
	switch {
	case c.oid == 0 && !c.all:
		return "-"
	case c.oid == 0:
		return "*"
	case c.all:
		return strconv.FormatUint(uint64(c.oid), 10) + "*"
	}
	return strconv.FormatUint(uint64(c.oid), 10)
}

// parseClaim reads a claim from its text.
func parseClaim(s string) (claim, bool) {
	var c claim
	if s == "-" {
		return c, true
	}
	if rest, ok := strings.CutSuffix(s, "*"); ok {
		c.all = true
		s = rest
		if s == "" {
			return c, true
		}
	}
	oid, err := strconv.ParseUint(s, 10, 32)
	if err != nil || oid == 0 {
		return claim{}, false
	}
	c.oid = uint32(oid)
	return c, true
}

// session is a session of an mtree command on a node.
type session struct {
	queries.MtreeSession
	cmd   string
	claim claim
	tag   string
}

// parseSession reads the command, the claim and the tag of a session from
// its application_name. For a name of another form it returns false and a
// session that claims no table, with the first word as its command.
func parseSession(s queries.MtreeSession) (session, bool) {
	words := strings.Fields(strings.TrimPrefix(s.AppName, queries.MtreeAppNamePrefix))
	out := session{MtreeSession: s, cmd: "mtree"}
	if len(words) > 0 {
		out.cmd = "mtree " + words[0]
	}
	if len(words) != 3 {
		return out, false
	}
	c, ok := parseClaim(words[1])
	if !ok {
		return out, false
	}
	out.claim = c
	out.tag = words[2]
	return out, true
}

// holder describes the command of the session for the error of a busy
// table.
func (s session) holder() *types.TableHolder {
	return &types.TableHolder{
		Command:    s.cmd,
		Host:       s.ClientAddr,
		StartedAt:  s.BackendStart,
		BackendPID: s.PID,
	}
}

// releaseTimeout bounds the release of the tables on one node. The release
// runs also after the context of the task is cancelled.
const releaseTimeout = 30 * time.Second

// mtree teardown that finds only sessions without a claim looks again up to
// sessionEndTries times, sessionEndPause apart, before it gives up. Such a
// session is the start of a command, which sets its claim at once, or a
// connection of a command that just ended, which the server can show for a
// short time after the command closed it.
const (
	sessionEndTries = 10
	sessionEndPause = 200 * time.Millisecond
)

// heldNode is a node where the command holds its tables. conn shows the
// claim of the command in its application_name. It is not returned to the
// pool until the command ends, so the pool cannot close it, and the command
// runs its tree transactions on it.
type heldNode struct {
	name  string
	cmd   command
	pool  *pgxpool.Pool
	conn  *pgxpool.Conn
	claim claim
	// underListen is true if mtree listen holds the table of an
	// mtree table-diff on the node. The diff then runs without the table:
	// it does not read the changes of CDC on the node and compares the
	// tree that listen keeps.
	underListen bool
}

// held is the set of nodes that a command holds.
type held struct {
	cmd   command
	nodes map[string]*heldNode
	order []string
}

// node returns the held node named name, or nil.
func (h *held) node(name string) *heldNode {
	if h == nil {
		return nil
	}
	return h.nodes[name]
}

// heldPool returns the pool of the node that the command holds.
func (m *MerkleTreeTask) heldPool(name string) (*pgxpool.Pool, error) {
	n := m.held.node(name)
	if n == nil {
		return nil, fmt.Errorf("node %s is not held by the command", name)
	}
	return n.pool, nil
}

// heldConn returns the connection that holds the tables on the node.
func (m *MerkleTreeTask) heldConn(name string) (*pgxpool.Conn, error) {
	n := m.held.node(name)
	if n == nil {
		return nil, fmt.Errorf("node %s is not held by the command", name)
	}
	if n.conn == nil {
		return nil, fmt.Errorf("node %s: the connection that holds the table is lost", name)
	}
	return n.conn, nil
}

// sessionName returns the application_name of a session of cmd with the
// claim c, for example "ace mtree update 16384 1f2e3d4c5b6a79880a1b2c3d".
func (m *MerkleTreeTask) sessionName(cmd command, c claim) string {
	if m.sessionTag == "" {
		b := make([]byte, 12)
		_, _ = rand.Read(b)
		m.sessionTag = hex.EncodeToString(b)
	}
	return queries.MtreeAppNamePrefix + strings.TrimPrefix(cmd.String(), "mtree ") + " " + c.String() + " " + m.sessionTag
}

// poolOptions returns the options of the pool that cmd opens on a node.
// The connection that holds the tables comes from this pool and runs the
// tree transaction, so it counts in the connection limit of the node. The
// connections of the pool claim no table: only the held connection does.
func (m *MerkleTreeTask) poolOptions(cmd command) (auth.ConnectionOptions, error) {
	var opts auth.ConnectionOptions
	switch cmd {
	case cmdBuild:
		_, _, poolSize, err := buildWorkerPlan(runtime.NumCPU(), m.MaxCpuRatio, m.MaxConnections)
		if err != nil {
			return auth.ConnectionOptions{}, err
		}
		opts = auth.ConnectionOptions{PoolSize: poolSize}
	case cmdDiff:
		n := workerCount(runtime.NumCPU(), m.MaxCpuRatio, m.MaxConnections)
		opts = auth.ConnectionOptions{PoolSize: diffPoolSize(n, m.MaxConnections)}
	case cmdListen:
		opts = auth.ConnectionOptions{PoolSize: 1}
	default:
		opts = m.connOpts()
	}
	opts.ApplicationName = m.sessionName(cmd, claim{})
	return opts, nil
}

// HoldTables takes the tables of the command of m.Mode on every node of the
// task and keeps them until ReleaseTables. A command that starts while its
// tables are held uses them and does not take them again. The HTTP API
// calls it before it answers, so that a busy table gets an answer at once.
// An error of the options wraps ErrInvalidTask, and a busy table is a
// utils.TableBusyError.
func (m *MerkleTreeTask) HoldTables() error {
	cmd, err := commandOfMode(m.Mode)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidTask, err)
	}
	switch cmd {
	case cmdTeardown:
		if err := m.validateInit(); err != nil {
			return fmt.Errorf("%w: validation failed: %w", ErrInvalidTask, err)
		}
	case cmdTeardownTable:
		if err := m.validateTeardownTable(); err != nil {
			return fmt.Errorf("%w: validation failed: %w", ErrInvalidTask, err)
		}
	}
	_, err = m.holdFor(cmd)
	return err
}

// ReleaseTables releases the tables that HoldTables took.
func (m *MerkleTreeTask) ReleaseTables() {
	m.releaseHeld()
}

// holdFor takes the tables of cmd on every node of the task before the
// command does any work. On each node it opens the pool of the command and
// takes one connection from it that it keeps until the end. It sets the
// claim of the command in the application_name of that connection, and
// then looks in pg_stat_activity for a session of another command whose
// claim meets it. Two commands that start at the same time on one table set
// their claims before they look, so at least one of them sees the other.
// mtree teardown claims no table, and stops if any other mtree command
// works on the node.
//
// It never waits for another command. If a table is busy on a node, it
// releases what it took on all nodes and returns a utils.TableBusyError.
// When the process of a command ends, its sessions end, and its claims
// with them.
//
// If the tables are already held, holdFor does nothing, and the returned
// function does nothing too. Otherwise the returned function releases the
// tables and closes the pools.
func (m *MerkleTreeTask) holdFor(cmd command) (func(), error) {
	if m.held != nil {
		return func() {}, nil
	}
	opts, err := m.poolOptions(cmd)
	if err != nil {
		return nil, err
	}
	ctx := m.Ctx
	if ctx == nil {
		ctx = context.Background()
	}
	h := &held{cmd: cmd, nodes: make(map[string]*heldNode)}
	for _, nodeInfo := range m.ClusterNodes {
		name := fmt.Sprint(nodeInfo["Name"])
		n, err := m.holdNode(ctx, cmd, name, nodeInfo, opts)
		if n != nil {
			h.nodes[name] = n
			h.order = append(h.order, name)
		}
		if err != nil {
			releaseHeldNodes(h)
			return nil, err
		}
	}
	m.held = h
	return m.releaseHeld, nil
}

// holdNode opens the pool of cmd on one node and takes the tables of cmd on
// it. It returns the node also with an error, so that the caller releases
// what it took.
func (m *MerkleTreeTask) holdNode(ctx context.Context, cmd command, name string, nodeInfo map[string]any, opts auth.ConnectionOptions) (*heldNode, error) {
	pool, err := auth.GetSizedClusterNodeConnection(nodeInfo, opts)
	if err != nil {
		return nil, fmt.Errorf("failed to get connection pool for node %s: %w", name, err)
	}
	conn, err := pool.Acquire(ctx)
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("failed to get a connection to node %s: %w", name, err)
	}
	n := &heldNode{name: name, cmd: cmd, pool: pool, conn: conn}

	// The connection can be idle for a long time, for example while a
	// build hashes the leaves. The server must not end the session for
	// that: the claim of the command ends with it.
	if _, err := conn.Exec(ctx, "SET idle_session_timeout = 0"); err != nil {
		return n, fmt.Errorf("node %s: failed to turn off idle_session_timeout for the connection that holds the tables: %w", name, err)
	}

	switch cmd {
	case cmdTeardown:
		// Teardown removes the trees of all tables: any other mtree
		// command is in its way, also one that claims no table yet, such
		// as a first build that has just started.
		return n, m.checkTeardown(ctx, n)
	case cmdListen:
		return n, m.holdListen(ctx, n)
	}

	oid, found, err := queries.TableOID(ctx, conn, m.Schema, m.Table)
	if err != nil {
		return n, fmt.Errorf("node %s: %w", name, err)
	}
	if !found {
		logger.Debug("table %s.%s does not exist on node %s; %s does not take it", m.Schema, m.Table, name, cmd)
		return n, nil
	}
	if err := m.setClaim(ctx, n, claim{oid: oid}); err != nil {
		return n, err
	}
	trees, err := m.treeOIDs(ctx, n)
	if err != nil {
		return n, err
	}
	_, hasTree := trees[oid]
	inWay := func(s session) bool {
		return s.claim.oid == oid || (s.claim.all && hasTree)
	}
	// A diff goes on next to mtree listen.
	onlyListen := func(others []session) bool {
		if cmd != cmdDiff {
			return false
		}
		for _, s := range others {
			if s.cmd != cmdListen.String() {
				return false
			}
		}
		return true
	}
	others, err := m.otherSessions(ctx, n, inWay)
	if err != nil {
		return n, err
	}
	if len(others) == 0 {
		return n, nil
	}
	if !onlyListen(others) {
		// Name a holder that is not mtree listen if there is one: the
		// table stays busy after listen stops while such a holder runs.
		blocker := others[0]
		for _, s := range others {
			if s.cmd != cmdListen.String() {
				blocker = s
				break
			}
		}
		return n, &utils.TableBusyError{Node: name, Table: m.Schema + "." + m.Table, Holder: blocker.holder()}
	}
	busy := &utils.TableBusyError{Node: name, Table: m.Schema + "." + m.Table, Holder: others[0].holder()}
	if m.NoCDC {
		// The diff reads the changes of CDC on no node, so its result is
		// as complete as without listen.
		logger.Info("node %s: table %s is held by %s; mtree table-diff compares the tree that mtree listen keeps on this node",
			name, busy.Table, busy.Holder)
	} else {
		logger.Warn("node %s: table %s is held by %s; mtree table-diff compares the tree that mtree listen keeps "+
			"on this node and does not read the changes of CDC there, so the result is incomplete",
			name, busy.Table, busy.Holder)
	}
	n.underListen = true
	return n, nil
}

// holdListen takes on node n every table that CDC tracks: it claims all
// of them, also the ones that CDC starts to track later. It stops if
// another command holds a table with a tree.
func (m *MerkleTreeTask) holdListen(ctx context.Context, n *heldNode) error {
	if err := m.setClaim(ctx, n, claim{all: true}); err != nil {
		return err
	}
	trees, err := m.treeOIDs(ctx, n)
	if err != nil {
		return err
	}
	inWay := func(s session) bool {
		_, hasTree := trees[s.claim.oid]
		return s.claim.all || hasTree
	}
	others, err := m.otherSessions(ctx, n, inWay)
	if err != nil {
		return err
	}
	if len(others) == 0 {
		return nil
	}
	return &utils.TableBusyError{Node: n.name, Table: trees[others[0].claim.oid], Holder: others[0].holder()}
}

// setClaim sets the claim c in the application_name of the held connection
// of node n.
func (m *MerkleTreeTask) setClaim(ctx context.Context, n *heldNode, c claim) error {
	if err := queries.SetApplicationName(ctx, n.conn, m.sessionName(n.cmd, c)); err != nil {
		return fmt.Errorf("node %s: %w", n.name, err)
	}
	n.claim = c
	return nil
}

// treeOIDs returns the tables that have a Merkle tree on node n, by OID.
// CDC tracks every such table, so these are the tables that a claim of
// every tracked table covers.
func (m *MerkleTreeTask) treeOIDs(ctx context.Context, n *heldNode) (map[uint32]string, error) {
	oids, err := queries.TreeTableOIDs(ctx, n.conn)
	if err != nil {
		return nil, fmt.Errorf("node %s: %w", n.name, err)
	}
	return oids, nil
}

// otherSessions returns the sessions of other mtree commands on node n for
// which inWay is true, and every session of mtree teardown: teardown
// removes the trees of all tables, so it is in the way of every command,
// also of one that starts after the teardown looked at the node. A command
// clears its claims before it closes its connections, so a claim that it
// finds belongs to a command that runs.
func (m *MerkleTreeTask) otherSessions(ctx context.Context, n *heldNode, inWay func(session) bool) ([]session, error) {
	all, err := queries.ListMtreeSessions(ctx, n.conn)
	if err != nil {
		return nil, fmt.Errorf("node %s: %w", n.name, err)
	}
	var others []session
	for _, s := range all {
		// A session with a name of another form claims no table.
		ps, ok := parseSession(s)
		if ok && ps.tag == m.sessionTag {
			continue
		}
		if inWay(ps) || ps.cmd == cmdTeardown.String() {
			others = append(others, ps)
		}
	}
	return others, nil
}

// checkTeardown returns a utils.TableBusyError if another mtree command
// works on node n. A session with a claim, or of another teardown, stops
// teardown at once. If only sessions without a claim are left, it looks
// again for a short time: they belong to a command that starts or that just
// ended.
func (m *MerkleTreeTask) checkTeardown(ctx context.Context, n *heldNode) error {
	for try := 0; ; try++ {
		others, err := m.otherSessions(ctx, n, func(session) bool { return true })
		if err != nil {
			return err
		}
		if len(others) == 0 {
			return nil
		}
		for _, s := range others {
			if s.claim != (claim{}) || s.cmd == cmdTeardown.String() || try == sessionEndTries {
				return &utils.TableBusyError{Node: n.name, Holder: s.holder()}
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(sessionEndPause):
		}
	}
}

// listenBusy returns the error of a busy table if err says that
// mtree listen holds the table, and nil otherwise.
func listenBusy(err error) *utils.TableBusyError {
	var busy *utils.TableBusyError
	if errors.As(err, &busy) && busy.Holder != nil && busy.Holder.Command == cmdListen.String() {
		return busy
	}
	return nil
}

// underListen reports whether mtree listen holds the table of the command
// on the node name.
func (m *MerkleTreeTask) underListen(name string) bool {
	n := m.held.node(name)
	return n != nil && n.underListen
}

// IncompleteError returns an error with exit code utils.ExitIncomplete if
// the last mtree table-diff did not read the changes of CDC on some nodes,
// so that its result is not complete. Otherwise it returns nil.
func (m *MerkleTreeTask) IncompleteError() error {
	if len(m.CDCSkippedNodes) == 0 {
		return nil
	}
	return &utils.ExitCodeError{
		Code: utils.ExitIncomplete,
		Err: fmt.Errorf("the diff is incomplete: it did not read the changes of CDC on node(s) %s and compared their trees as they were",
			strings.Join(m.CDCSkippedNodes, ", ")),
	}
}

// holdTrackedForDrain takes, on the held node name, every table that CDC
// tracks, for the time of the CDC drain of the node: the drain changes the
// trees of all these tables. It adds all tracked tables to the claim of the
// command. If another command holds a table, the drain must not run: it
// puts the claim back and returns the utils.TableBusyError, and the caller
// skips the drain of the node. A first build of a table that CDC does not
// track yet stops the drain too. The returned function puts the claim
// back.
func (m *MerkleTreeTask) holdTrackedForDrain(name string) (func(), error) {
	n := m.held.node(name)
	if n == nil {
		return nil, fmt.Errorf("node %s is not held by the command", name)
	}
	if n.conn == nil {
		return nil, fmt.Errorf("node %s: the connection that holds the table is lost", name)
	}
	ctx := m.Ctx
	if ctx == nil {
		ctx = context.Background()
	}
	own := n.claim
	release := func() {
		rctx, cancel := context.WithTimeout(context.Background(), releaseTimeout)
		defer cancel()
		if n.conn == nil {
			return
		}
		if err := m.setClaim(rctx, n, own); err != nil {
			logger.Warn("%v", err)
			dropHeldConn(n)
		}
	}
	if err := m.setClaim(ctx, n, claim{oid: own.oid, all: true}); err != nil {
		release()
		return nil, err
	}
	others, err := m.otherSessions(ctx, n, func(s session) bool { return s.claim != (claim{}) })
	if err != nil {
		release()
		return nil, err
	}
	if len(others) > 0 {
		release()
		return nil, &utils.TableBusyError{Node: name, Holder: others[0].holder()}
	}
	return release, nil
}

// releaseHeld releases the tables of the command and closes its pools.
func (m *MerkleTreeTask) releaseHeld() {
	h := m.held
	m.held = nil
	releaseHeldNodes(h)
}

// releaseHeldNodes releases every node of h.
func releaseHeldNodes(h *held) {
	if h == nil {
		return
	}
	for _, name := range h.order {
		releaseNode(h.nodes[name])
	}
}

// releaseNode clears the claim of the command on the held connection,
// gives the connection back and closes the pool. The server can show a
// closed connection for a short time, so the claim is cleared first: a
// command that comes next does not find it. If the claim cannot be
// cleared, it ends with the session.
func releaseNode(n *heldNode) {
	if n.conn != nil {
		ctx, cancel := context.WithTimeout(context.Background(), releaseTimeout)
		if err := queries.SetApplicationName(ctx, n.conn, ""); err != nil {
			logger.Debug("node %s: clearing the claim: %v", n.name, err)
		}
		cancel()
		n.conn.Release()
		n.conn = nil
	}
	n.pool.Close()
}

// dropHeldConn closes the held connection of n when its claim could not be
// set back: the session ends, and its claim with it. The node can do no
// more work after it.
func dropHeldConn(n *heldNode) {
	ctx, cancel := context.WithTimeout(context.Background(), releaseTimeout)
	defer cancel()
	if err := n.conn.Conn().Close(ctx); err != nil {
		logger.Debug("node %s: closing the connection that held the tables: %v", n.name, err)
	}
	n.conn.Release()
	n.conn = nil
}

// listenCheckInterval is how often mtree listen checks the connections that
// hold its tables.
const listenCheckInterval = 10 * time.Second

// WatchHeldConnections checks, every listenCheckInterval, the connection
// that holds the tables of mtree listen on every node. It returns nil when
// ctx ends. It returns an error when such a connection is lost: its claim
// ended with it, so mtree listen must stop. The tables must be held with
// HoldTables first.
func (m *MerkleTreeTask) WatchHeldConnections(ctx context.Context) error {
	h := m.held
	if h == nil || h.cmd != cmdListen {
		return nil
	}
	ticker := time.NewTicker(listenCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
		for _, name := range h.order {
			n := h.nodes[name]
			if n.conn == nil || n.conn.Conn().IsClosed() {
				return fmt.Errorf("node %s: the connection that holds the tracked tables is lost, so other commands can take them", n.name)
			}
			// A query finds a session that the server ended while the
			// connection was idle.
			if _, err := n.conn.Exec(ctx, "SELECT 1"); err != nil && ctx.Err() == nil {
				return fmt.Errorf("node %s: the connection that holds the tracked tables is lost, so other commands can take them: %w", n.name, err)
			}
		}
	}
}
