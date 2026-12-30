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
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/db/queries"
	auth "github.com/pgedge/ace/internal/infra/db"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/logger"
	"github.com/pgedge/ace/pkg/types"
)

// schemaComment marks the schema that blockmap init created. blockmap uses
// and drops only a schema with this comment.
const schemaComment = "Schema of pgEdge ACE blockmap, created by blockmap init. blockmap teardown drops it with CASCADE."

// undoTimeout limits the time spent to drop the objects of a failed init.
const undoTimeout = 30 * time.Second

// nodeState is what blockmap init and teardown find on a node.
type nodeState struct {
	name string
	// info is the node as the cluster file describes it.
	info   types.Node
	pool   *pgxpool.Pool
	exists bool
	// publication and slot are the names that blockmap init recorded in
	// the schema of blockmap, in the transaction that created the schema.
	// Every command other than init uses them, not the names in ace.yaml.
	publication string
	slot        string
	// pubTaken and slotTaken are true if a publication or a replication
	// slot with the name from ace.yaml exists on the node. Only init uses
	// them.
	pubTaken  bool
	slotTaken bool
	// slotPID is the backend of the walsender that holds the recorded slot,
	// or nil.
	slotPID *int32
	// slotExists is true if the recorded slot exists on the node.
	slotExists bool
	// claim is the claim that the sessions of the command show on the node.
	claim claimSet
	// layout is the comment of the metadata table of blockmap, or nil.
	layout *string
}

// openNodes opens a pool to every node of the task, with sessions that show
// the claim c, and reads the state of blockmap on it. It only reads. Before
// it reads, it connects to every node, so that its error names all nodes
// that it cannot connect to. The caller closes the pools.
func (t *Task) openNodes(c claimSet) ([]*nodeState, error) {
	var nodes []*nodeState
	for _, nodeInfo := range t.ClusterNodes {
		name := nodeInfo.Name
		pool, err := t.openPool(nodeInfo, c)
		if err != nil {
			closeNodes(nodes)
			return nil, fmt.Errorf("failed to get connection pool for node %s: %w", name, err)
		}
		nodes = append(nodes, &nodeState{name: name, info: nodeInfo, pool: pool, claim: c})
	}
	if err := t.checkConnect(nodes); err != nil {
		closeNodes(nodes)
		return nil, err
	}
	for _, n := range nodes {
		if err := readNodeState(t.Ctx, n); err != nil {
			closeNodes(nodes)
			return nil, err
		}
		if err := t.checkLayout(n); err != nil {
			closeNodes(nodes)
			return nil, err
		}
	}
	return nodes, nil
}

// checkLayout returns an error if blockmap on node n has a metadata table
// of another layout than this release of ACE uses. ACE does not change a
// stored metadata table, so only teardown and init can replace it. init,
// teardown and teardown-table do not use the metadata table in a way that
// depends on its layout, so they do not check it.
func (t *Task) checkLayout(n *nodeState) error {
	switch t.command {
	case "init", "teardown", "teardown-table":
		return nil
	}
	if !n.exists || (n.layout != nil && *n.layout == metadataLayout) {
		return nil
	}
	found := "no layout"
	if n.layout != nil {
		found = "the layout " + strings.TrimPrefix(*n.layout, "ace blockmap metadata, layout ")
	}
	return fmt.Errorf("node %s: the metadata table of blockmap has %s, and this release of ACE needs the layout %s. "+
		"HINT: run blockmap teardown and blockmap init, and then build the block lists again",
		n.name, found, strings.TrimPrefix(metadataLayout, "ace blockmap metadata, layout "))
}

// checkConnect connects to every node and returns an error that names all
// nodes that it cannot connect to, or nil.
func (t *Task) checkConnect(nodes []*nodeState) error {
	var failed []string
	for _, n := range nodes {
		if err := n.pool.Ping(t.Ctx); err != nil {
			// After the end of ctx every ping fails; the cause is
			// the error, not the nodes.
			if cause := context.Cause(t.Ctx); cause != nil {
				return cause
			}
			failed = append(failed, fmt.Sprintf("%s (%v)", n.name, err))
		}
	}
	if len(failed) == 0 {
		return nil
	}
	if t.changesStructure() {
		return fmt.Errorf("blockmap %s must change every node, and it cannot connect to node(s) %s; no node was changed. "+
			"HINT: make the node available again, or remove it from the cluster configuration to work without it",
			t.command, strings.Join(failed, ", "))
	}
	return fmt.Errorf("cannot connect to node(s) %s. HINT: select the other nodes with --nodes",
		strings.Join(failed, ", "))
}

// readNodeState fills n from the catalog of its node.
func readNodeState(ctx context.Context, n *nodeState) error {
	cfg := config.Get().BlockMap
	var err error
	if n.exists, err = checkSchema(ctx, n.pool, cfg.SchemaName(), n.name); err != nil {
		return err
	}
	if n.exists {
		if err := readRecord(ctx, n); err != nil {
			return err
		}
		if err := n.pool.QueryRow(ctx, metadataLayoutSQL, cfg.SchemaName()).Scan(&n.layout); err != nil {
			return fmt.Errorf("node %s: failed to read the layout of the metadata of blockmap: %w", n.name, err)
		}
	}
	err = n.pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_publication WHERE pubname = $1),
			EXISTS (SELECT 1 FROM pg_catalog.pg_replication_slots WHERE slot_name = $2)`,
		cfg.Publication(), cfg.Slot()).Scan(&n.pubTaken, &n.slotTaken)
	if err != nil {
		return fmt.Errorf("node %s: failed to look for the publication and the slot of blockmap: %w", n.name, err)
	}
	if !n.exists {
		return nil
	}
	if n.slotPID, err = queries.GetActiveSlotPID(ctx, n.pool, n.slot); err != nil {
		return fmt.Errorf("node %s: failed to check replication slot %s: %w", n.name, n.slot, err)
	}
	err = n.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_replication_slots WHERE slot_name = $1)`,
		n.slot).Scan(&n.slotExists)
	if err != nil {
		return fmt.Errorf("node %s: failed to look for replication slot %s: %w", n.name, n.slot, err)
	}
	return nil
}

// readRecord reads the names of the publication and the slot that
// blockmap init recorded in the schema of blockmap.
func readRecord(ctx context.Context, n *nodeState) error {
	if err := n.pool.QueryRow(ctx, cdcRecordSQL()).Scan(&n.publication, &n.slot); err != nil {
		return fmt.Errorf("node %s: failed to read the CDC metadata of blockmap: %w", n.name, err)
	}
	return nil
}

// closeNodes closes the pools of nodes.
func closeNodes(nodes []*nodeState) {
	for _, n := range nodes {
		closePool(n.pool)
	}
}

// checkSchema returns whether the schema sch exists on a node. A schema
// that exists without the mark of blockmap init is an error: blockmap does
// not use it and does not drop it.
func checkSchema(ctx context.Context, db queries.DBQuerier, sch, nodeName string) (bool, error) {
	var comment *string
	err := db.QueryRow(ctx, `
		SELECT pg_catalog.obj_description(n.oid, 'pg_namespace')
		FROM pg_catalog.pg_namespace n
		WHERE n.nspname = $1`, sch).Scan(&comment)
	if err == pgx.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("node %s: failed to read schema %s: %w", nodeName, sch, err)
	}
	if comment == nil || *comment != schemaComment {
		return true, fmt.Errorf("schema %s on node %s: %w; set blockmap.schema in ace.yaml to a schema that does not exist",
			pgx.Identifier{sch}.Sanitize(), nodeName, ErrForeignSchema)
	}
	return true, nil
}

// Init creates on every node of the cluster where blockmap does not exist
// the schema of blockmap, its CDC metadata table, its publication and its
// replication slot. A node where blockmap exists is not changed, so init
// can run again after it changed only some nodes, or after a node joined
// the cluster. Init changes no node if it finds on a node an object that
// it would create and use alone but did not create there, if the recorded
// slot is missing on a node with blockmap, or if blockmap exists on every
// node.
func (t *Task) Init() error {
	t.command = "init"
	if err := checkNames(); err != nil {
		return err
	}
	nodes, err := t.openTaskNodes(claimSet(letterExclusive))
	if err != nil {
		return err
	}
	defer closeNodes(nodes)
	if err := t.checkConflicts(nodes, ""); err != nil {
		return fmt.Errorf("%w; no node was changed", err)
	}
	var todo []int
	for i, n := range nodes {
		if err := initRefusal(n); err != nil {
			return err
		}
		if n.exists {
			logger.Info("blockmap is already initialised on node %s", n.name)
			continue
		}
		todo = append(todo, i)
	}
	if len(todo) == 0 {
		return fmt.Errorf("%w on every node; no node was changed. "+
			"HINT: to start change tracking again from nothing, run 'blockmap teardown' first", ErrAlreadyInitialised)
	}
	var done []string
	for _, i := range todo {
		if err := t.initNode(nodes[i], t.ClusterNodes[i]); err != nil {
			return t.partialError(done, nodes[i].name, err)
		}
		done = append(done, nodes[i].name)
	}
	return nil
}

// initRefusal returns the reason why init must not change any node because
// of what it found on n, or nil.
func initRefusal(n *nodeState) error {
	cfg := config.Get().BlockMap
	switch {
	case n.exists && !n.slotExists:
		return fmt.Errorf("node %s: blockmap exists, but its replication slot %s does not; no node was changed. "+
			"HINT: run 'blockmap teardown', then 'blockmap init'", n.name, n.slot)
	case n.exists:
		return nil
	case n.pubTaken:
		return fmt.Errorf("node %s: publication %s: %w; no node was changed. "+
			"HINT: set blockmap.publication_name in ace.yaml to a name that is not in use",
			n.name, cfg.Publication(), ErrNameInUse)
	case n.slotTaken:
		return fmt.Errorf("node %s: replication slot %s: %w; no node was changed. "+
			"HINT: set blockmap.slot_name in ace.yaml to a name that is not in use. "+
			"A failed blockmap init can leave this slot, and it then keeps WAL. Drop it by hand only after you have checked "+
			"that blockmap created it and that no consumer needs it",
			n.name, cfg.Slot(), ErrNameInUse)
	}
	return nil
}

// initNode does the work of blockmap init on one node. The schema, the
// metadata table, the publication and the record of the names of the
// publication and the slot are created in one transaction, before the slot:
// the consistent point of the slot is then after the commit of the
// publication, so the stream of the slot never starts before the publication
// exists. If the slot cannot be created, the objects of the transaction are
// dropped again.
func (t *Task) initNode(n *nodeState, nodeInfo types.Node) error {
	cfg := config.Get().BlockMap
	logger.Info("Initialising blockmap on node %s", n.name)

	err := pgx.BeginFunc(t.Ctx, n.pool, func(tx pgx.Tx) error {
		for _, s := range initSchemaSQL() {
			if _, err := tx.Exec(t.Ctx, s); err != nil {
				return err
			}
		}
		if err := revokeGrantees(t.Ctx, tx, cfg.SchemaName()); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Ctx, createPublicationSQL(cfg.Publication())); err != nil {
			return err
		}
		_, err := tx.Exec(t.Ctx, insertCDCMetadataSQL(), cfg.Publication(), cfg.Slot())
		return err
	})
	if err != nil {
		return fmt.Errorf("node %s: failed to create the schema and the publication of blockmap: %w", n.name, err)
	}

	if err := createSlot(t.Ctx, nodeInfo, cfg.Slot()); err != nil {
		undoInit(t.Ctx, n)
		return fmt.Errorf("node %s: failed to create replication slot %s: %w. "+
			"If the connection was lost, the slot can exist, and it then keeps WAL. Drop it by hand only after you have checked "+
			"that this init created it and that no consumer needs it", n.name, cfg.Slot(), err)
	}
	logger.Info("blockmap initialised on node %s", n.name)
	return nil
}

// undoInit drops the publication and the schema that a failed init created
// on n. It only logs its own errors. It does not stop when ctx is
// cancelled.
func undoInit(ctx context.Context, n *nodeState) {
	cfg := config.Get().BlockMap
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), undoTimeout)
	defer cancel()
	if _, err := n.pool.Exec(ctx, dropPublicationSQL(cfg.Publication())); err != nil {
		logger.Warn("node %s: failed to drop publication %s: %v", n.name, cfg.Publication(), err)
	}
	if _, err := n.pool.Exec(ctx, dropSchemaSQL()); err != nil {
		logger.Warn("node %s: failed to drop schema %s: %v", n.name, cfg.SchemaName(), err)
	}
}

// revokeGrantees takes all privileges on the schema sch from every role
// other than its owner. A default privilege can give them to a role when
// the schema is created.
func revokeGrantees(ctx context.Context, tx pgx.Tx, sch string) error {
	rows, err := tx.Query(ctx, `
		SELECT DISTINCT r.rolname
		FROM pg_catalog.pg_namespace n
			CROSS JOIN LATERAL pg_catalog.aclexplode(n.nspacl) a
			JOIN pg_catalog.pg_roles r ON r.oid = a.grantee
		WHERE n.nspname = $1 AND a.grantee <> n.nspowner`, sch)
	if err != nil {
		return err
	}
	roles, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, role := range roles {
		if _, err := tx.Exec(ctx, revokeRoleSQL(sch, role)); err != nil {
			return err
		}
	}
	return nil
}

// createSlot creates the logical replication slot of blockmap on a node. It
// fails if a slot of the same name exists. The name is quoted in the
// replication command, so a name that starts with a digit or is a word of
// that command still works.
func createSlot(ctx context.Context, nodeInfo types.Node, slot string) error {
	conn, err := auth.GetReplModeConnectionContext(ctx, nodeInfo)
	if err != nil {
		return fmt.Errorf("failed to get replication connection: %w", err)
	}
	defer conn.Close(context.Background())
	res, err := pglogrepl.CreateReplicationSlot(ctx, conn, pgx.Identifier{slot}.Sanitize(), "pgoutput",
		pglogrepl.CreateReplicationSlotOptions{Mode: pglogrepl.LogicalReplication})
	if err != nil {
		return err
	}
	logger.Info("Created replication slot %s at %s", slot, res.ConsistentPoint)
	return nil
}

// openTaskNodes checks the options of the task and opens its nodes, with
// sessions that show the claim c. The caller closes the pools.
func (t *Task) openTaskNodes(c claimSet) ([]*nodeState, error) {
	if err := t.validateCommon(); err != nil {
		return nil, fmt.Errorf("validation failed: %w", err)
	}
	return t.openNodes(c)
}

// slotBusyError returns an error for the first node where another process
// holds the slot of blockmap, with hint after it, or nil.
func slotBusyError(nodes []*nodeState, hint string) error {
	for _, n := range nodes {
		if n.slotPID != nil {
			return fmt.Errorf("node %s: %w (pid %d); %s", n.name, ErrSlotBusy, *n.slotPID, hint)
		}
	}
	return nil
}

// Teardown drops on every node of the task where blockmap exists the
// replication slot and the publication that blockmap init recorded there,
// and the schema of blockmap with CASCADE. A node without the schema of
// blockmap is not changed. Without Force, Teardown changes no node if
// another blockmap command runs on any node of the task, or if another
// process uses the slot on one of the nodes. It checks the claims also on
// nodes without blockmap, because an init can run there. It stops at a node
// where a process takes the slot after this check. On each node it drops
// the recorded slot first: without Force, a process that uses the slot now
// stops the teardown of the node before anything is dropped there. With
// Force, the process is ended.
func (t *Task) Teardown() error {
	t.command = "teardown"
	nodes, err := t.openTaskNodes(claimSet(letterExclusive))
	if err != nil {
		return err
	}
	defer closeNodes(nodes)
	used := usedNodes(nodes)
	if !t.Force {
		if err := t.checkConflicts(nodes, ""); err != nil {
			return fmt.Errorf("%w; no node was changed. HINT: wait for that command to end, or use --force", err)
		}
		if err := slotBusyError(used, "no node was changed. HINT: stop that process first, or use --force"); err != nil {
			return err
		}
	}
	var done []string
	for _, n := range used {
		if err := t.dropSlot(n); err != nil {
			return t.partialError(done, n.name, err)
		}
		// The node is changed once its slot is dropped, even if a later
		// drop fails.
		done = append(done, n.name)
		if err := t.dropObjects(n); err != nil {
			return t.partialError(done, n.name, err)
		}
	}
	return nil
}

// usedNodes returns the nodes where blockmap exists.
func usedNodes(nodes []*nodeState) []*nodeState {
	var used []*nodeState
	for _, n := range nodes {
		if !n.exists {
			logger.Info("blockmap does not exist on node %s; nothing to remove", n.name)
			continue
		}
		used = append(used, n)
	}
	return used
}

// dropObjects drops the recorded publication and the schema of blockmap on
// node n, after its slot is dropped.
func (t *Task) dropObjects(n *nodeState) error {
	cfg := config.Get().BlockMap
	if _, err := n.pool.Exec(t.Ctx, dropPublicationSQL(n.publication)); err != nil {
		return fmt.Errorf("node %s: failed to drop publication %s: %w", n.name, n.publication, err)
	}
	if _, err := n.pool.Exec(t.Ctx, dropSchemaSQL()); err != nil {
		return fmt.Errorf("node %s: failed to drop schema %s: %w", n.name, cfg.SchemaName(), err)
	}
	logger.Info("blockmap removed from node %s", n.name)
	return nil
}

// isSlotBusyErr reports whether err is the error "object in use" (SQLSTATE
// 55006), which PostgreSQL returns for a slot that another process uses.
func isSlotBusyErr(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "55006"
}

// dropSlot drops the recorded slot of node n. Without Force it does not end
// a process that uses the slot: the drop then fails. A missing slot, such
// as one that a failed init did not create, is no error.
func (t *Task) dropSlot(n *nodeState) error {
	if t.Force {
		if err := queries.DropReplicationSlot(t.Ctx, n.pool, n.slot); err != nil {
			return fmt.Errorf("node %s: failed to drop replication slot %s: %w", n.name, n.slot, err)
		}
		return nil
	}
	_, err := n.pool.Exec(t.Ctx, dropSlotSQL, n.slot)
	if isSlotBusyErr(err) {
		return fmt.Errorf("node %s: %w. HINT: stop that process, or use --force", n.name, ErrSlotBusy)
	}
	if err != nil {
		return fmt.Errorf("node %s: failed to drop replication slot %s: %w", n.name, n.slot, err)
	}
	return nil
}

// TeardownTable removes the block list of the table of the task from every
// node and takes the table out of the publication of blockmap. It does not
// run while another blockmap command runs on a node of the task, or while
// another process uses the slot on a node.
func (t *Task) TeardownTable() error {
	t.command = "teardown-table"
	schema, table, err := splitTableName(t.QualifiedTableName)
	if err != nil {
		return err
	}
	nodes, err := t.openTaskNodes(claimSet(letterExclusive))
	if err != nil {
		return err
	}
	defer closeNodes(nodes)
	if err := t.checkConflicts(nodes, schema+"."+table); err != nil {
		return err
	}
	if err := slotBusyError(nodes, "stop it before blockmap teardown-table"); err != nil {
		return err
	}
	var done []string
	used := usedNodes(nodes)
	for _, n := range used {
		err := pgx.BeginFunc(t.Ctx, n.pool, func(tx pgx.Tx) error {
			return removeBlockList(t.Ctx, tx, n.publication, schema, table)
		})
		if err != nil {
			return t.partialError(done, n.name,
				fmt.Errorf("node %s: failed to remove the block list of %s: %w", n.name, t.QualifiedTableName, err))
		}
		logger.Info("Block list of %s removed from node %s", t.QualifiedTableName, n.name)
		done = append(done, n.name)
	}
	return nil
}

// removeBlockList takes schema.table out of the publication pub of
// blockmap, drops its block table and deletes its metadata row, in tx.
func removeBlockList(ctx context.Context, tx pgx.Tx, pub, schema, table string) error {
	var inPub bool
	if err := tx.QueryRow(ctx, inPublicationSQL, pub, schema, table).Scan(&inPub); err != nil {
		return err
	}
	if inPub {
		if _, err := tx.Exec(ctx, dropFromPublicationSQL(pub, schema, table)); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(ctx, dropBlockTableSQL(schema, table)); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, deleteMetadataSQL(), schema, table)
	return err
}
