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
//
// When adding preserve-origin or replication-origin session code: do not ignore
// ResetReplicationOriginSession errors in defers. Handle them (e.g. log and avoid
// reusing the connection) so stale session origin cannot bleed into later batches.

package repair

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/internal/consistency/claim"
	planner "github.com/pgedge/ace/internal/consistency/repair/plan"
	auth "github.com/pgedge/ace/internal/infra/db"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/logger"
	"github.com/pgedge/ace/pkg/taskstore"
	"github.com/pgedge/ace/pkg/types"
)

type RepairReport struct {
	OperationType           string         `json:"operation_type"`
	Mode                    string         `json:"mode"`
	Timestamp               string         `json:"time_stamp"`
	SuppliedArgs            map[string]any `json:"supplied_args"`
	DatabaseCredentialsUsed types.Database `json:"database_credentials_used"`
	Changes                 map[string]any `json:"changes"`
	RunTimeSeconds          float64        `json:"run_time,omitempty"`
}

type TableRepairTask struct {
	types.Task
	types.DerivedFields

	QualifiedTableName string
	DBName             string
	Nodes              string

	DiffFilePath  string
	SourceOfTruth string

	RepairPlanPath string
	RepairPlan     *planner.RepairPlanFile

	QuietMode      bool
	DryRun         bool
	InsertOnly     bool
	UpsertOnly     bool
	FireTriggers   bool
	GenerateReport bool
	FixNulls       bool // TBD
	Bidirectional  bool
	RecoveryMode   bool
	PreserveOrigin bool

	InvokeMethod string // TBD
	ClientRole   string // TBD

	taskstore.StoreOptions

	Pools map[string]*pgxpool.Pool

	// conns holds, by node name, the connection to the node that the repair
	// takes when it prepares and keeps until it ends. All the work of the
	// repair on the node goes through it, and it shows the claim of the
	// repair on the table of the node.
	conns map[string]*pgxpool.Conn
	// claimTag is the tag of the claims of this run.
	claimTag string

	// diff is the diff result that the repair works on.
	diff   *diffInput
	report *RepairReport

	// castTypes holds, by node name as ColTypes, the types that a text value
	// of each column is cast to: the type of the column without its type
	// modifier. A node, not a host:port, owns the types: two nodes can be two
	// databases of one server.
	castTypes map[string]map[string]string
	// compareValues, if set, decides the comparisons of a repair plan
	// instead of a query on a node.
	compareValues func(node string, cmps []textComparison) ([]bool, error)

	staleSkipLog *staleSkipLogger

	autoSelectedSourceOfTruth string
	autoSelectionFailedNode   string
	autoSelectionDetails      map[string]map[string]string

	spockPerNode map[string]bool

	// FailedOps lists the row operations that the last run did not apply.
	FailedOps []FailedRowOp
	// InDoubtOps lists the row operations of a command whose COMMIT got no
	// answer from the server: they may or may not be applied.
	InDoubtOps []FailedRowOp
	commandSeq map[string]int

	Ctx context.Context
}

// Defining these getters and setters to satisfy ClusterConfigProvider interface
func (tr *TableRepairTask) GetClusterName() string              { return tr.ClusterName }
func (tr *TableRepairTask) GetDBName() string                   { return tr.DBName }
func (tr *TableRepairTask) SetDBName(name string)               { tr.DBName = name }
func (tr *TableRepairTask) GetNodes() string                    { return tr.Nodes }
func (tr *TableRepairTask) GetNodeList() []string               { return tr.NodeList }
func (tr *TableRepairTask) SetNodeList(nl []string)             { tr.NodeList = nl }
func (tr *TableRepairTask) SetDatabase(db types.Database)       { tr.Database = db }
func (tr *TableRepairTask) GetClusterNodes() []map[string]any   { return tr.ClusterNodes }
func (tr *TableRepairTask) SetClusterNodes(cn []map[string]any) { tr.ClusterNodes = cn }

func NewTableRepairTask() *TableRepairTask {
	return &TableRepairTask{
		Task: types.Task{
			TaskID:     uuid.NewString(),
			TaskType:   taskstore.TaskTypeTableRepair,
			TaskStatus: taskstore.StatusPending,
		},
		InvokeMethod:   "cli",
		PreserveOrigin: false,
		Pools:          make(map[string]*pgxpool.Pool),
		Ctx:            context.Background(),
	}
}

func (t *TableRepairTask) closePools() {
	for name, conn := range t.conns {
		// The server can show a closed session for a short time, so the
		// claim is cleared first: a repair that comes next does not find
		// it. A claim that cannot be cleared ends with its session.
		ctx, cancel := context.WithTimeout(context.Background(), claimClearTimeout)
		if err := claim.Clear(ctx, conn); err != nil {
			logger.Debug("table-repair: clearing the claim on node %s: %v", name, err)
		}
		cancel()
		conn.Release()
		delete(t.conns, name)
	}
	for name, pool := range t.Pools {
		if pool != nil {
			pool.Close()
		}
		delete(t.Pools, name)
	}
}

// Close closes the connections of the task, and so ends its claims on the
// table. A run closes them when it ends; a task that is prepared but does
// not run must be closed.
func (t *TableRepairTask) Close() {
	t.closePools()
}

// dbOf returns the connection to nodeName that the repair holds, or the pool
// of the node before the repair takes its connection, or nil.
func (t *TableRepairTask) dbOf(nodeName string) queries.DBQuerier {
	if conn := t.conns[nodeName]; conn != nil {
		return conn
	}
	if pool := t.Pools[nodeName]; pool != nil {
		return pool
	}
	return nil
}

// connOf returns the connection to nodeName that the repair holds.
func (t *TableRepairTask) connOf(nodeName string) (*pgxpool.Conn, error) {
	conn := t.conns[nodeName]
	if conn == nil {
		return nil, fmt.Errorf("no connection to node %s: it is not a node of this repair", nodeName)
	}
	return conn, nil
}

// repairCommand is the command of table-repair in the application_name of
// its sessions.
const repairCommand = "table-repair"

// claimClearTimeout bounds the clearing of the claim on one node. It runs
// also after the context of the task is cancelled.
const claimClearTimeout = 5 * time.Second

// connOpts returns the options of the pools of the repair. Every session of
// the repair shows its command and the tag of the run, so that it is seen
// as a repair before it shows its claim.
func (t *TableRepairTask) connOpts() auth.ConnectionOptions {
	if t.claimTag == "" {
		t.claimTag = claim.NewTag()
	}
	return auth.ConnectionOptions{ApplicationName: claim.Name(repairCommand, claim.Claim{}, t.claimTag)}
}

// setRole makes the client role of the task the role of tx until tx ends.
// Outside the CLI a client role is required.
func (t *TableRepairTask) setRole(tx pgx.Tx, nodeName string) error {
	role := strings.TrimSpace(t.ClientRole)
	requireRole := t.InvokeMethod != "cli"
	if role == "" {
		if requireRole {
			return fmt.Errorf("client role in cert CN cannot be null")
		}
		return nil
	}

	// LOCAL: one connection runs many command transactions. A session-level
	// role would stay after the first commit, and the next command would set
	// session_replication_role and the replication origin as this role.
	roleSQL := fmt.Sprintf("SET LOCAL ROLE %s", pgx.Identifier{role}.Sanitize())
	if _, err := tx.Exec(t.Ctx, roleSQL); err != nil { // nosemgrep
		return fmt.Errorf("setting role %s on %s: %w", role, nodeName, err)
	}
	logger.Debug("SET LOCAL ROLE %s on %s", role, nodeName)
	return nil
}

// isSpockAvailable returns whether spock is installed on the given node,
// detecting lazily on first check per node. Returns an error if detection
// fails so callers don't silently fall back to the wrong repair mode.
func (t *TableRepairTask) isSpockAvailable(nodeName string) (bool, error) {
	if t.spockPerNode == nil {
		t.spockPerNode = make(map[string]bool)
	}
	if _, checked := t.spockPerNode[nodeName]; !checked {
		db := t.dbOf(nodeName)
		if db == nil {
			return false, fmt.Errorf("no connection to node %s", nodeName)
		}
		spockInstalled, err := queries.CheckSpockInstalled(t.Ctx, db)
		if err != nil {
			return false, fmt.Errorf("failed to detect spock extension on %s: %w", nodeName, err)
		}
		t.spockPerNode[nodeName] = spockInstalled
		logger.Info("spock extension on %s: %v", nodeName, spockInstalled)
	}
	return t.spockPerNode[nodeName], nil
}

// setupTransactionMode enables spock repair mode (when available), sets the session replication
// role, and applies the client role for a repair transaction.
// Returns true if spock repair mode was activated, false otherwise.
func (t *TableRepairTask) setupTransactionMode(tx pgx.Tx, nodeName string) (bool, error) {
	spockRepairModeActive := false
	spock, err := t.isSpockAvailable(nodeName)
	if err != nil {
		return false, err
	}
	if spock {
		if _, err := tx.Exec(t.Ctx, "SELECT spock.repair_mode(true)"); err != nil {
			return false, fmt.Errorf("enabling spock.repair_mode(true) on %s: %w", nodeName, err)
		}
		logger.Debug("spock.repair_mode(true) set on %s", nodeName)
		spockRepairModeActive = true
	}

	if t.FireTriggers {
		_, err = tx.Exec(t.Ctx, "SET session_replication_role = 'local'")
	} else {
		_, err = tx.Exec(t.Ctx, "SET session_replication_role = 'replica'")
	}
	if err != nil {
		return false, fmt.Errorf("setting session_replication_role on %s: %w", nodeName, err)
	}
	logger.Debug("session_replication_role set on %s (fire_triggers: %v)", nodeName, t.FireTriggers)

	if err := t.setRole(tx, nodeName); err != nil {
		return false, err
	}
	return spockRepairModeActive, nil
}

// disableSpockRepairMode disables spock repair mode on the given transaction.
// When spock is not available, this is a no-op.
func (t *TableRepairTask) disableSpockRepairMode(tx pgx.Tx, nodeName string) error {
	spock, err := t.isSpockAvailable(nodeName)
	if err != nil {
		return err
	}
	if !spock {
		return nil
	}
	_, err = tx.Exec(t.Ctx, "SELECT spock.repair_mode(false)")
	if err != nil {
		return fmt.Errorf("disabling spock.repair_mode(false) on %s: %w", nodeName, err)
	}
	logger.Debug("spock.repair_mode(false) set on %s", nodeName)
	return nil
}

func (tr *TableRepairTask) checkRepairOptionsCompatibility() error {
	incompatibleOptions := []struct {
		condition bool
		message   string
	}{
		{tr.Bidirectional && tr.UpsertOnly, "bidirectional and upsert_only cannot be used together"},
		{tr.Bidirectional && tr.FixNulls, "bidirectional and fix_nulls cannot be used together"},
		{tr.FixNulls && tr.InsertOnly, "insert_only and fix_nulls cannot be used together"},
		{tr.FixNulls && tr.UpsertOnly, "upsert_only and fix_nulls cannot be used together"},
		{tr.InsertOnly && tr.UpsertOnly, "insert_only and upsert_only cannot be used together"},
		{strings.TrimSpace(tr.RepairPlanPath) != "" && tr.FixNulls, "repair-plan and fix_nulls cannot be used together"},
		{strings.TrimSpace(tr.RepairPlanPath) != "" && tr.Bidirectional, "repair-plan and bidirectional cannot be used together"},
	}

	for _, rule := range incompatibleOptions {
		if rule.condition {
			return fmt.Errorf("%s", rule.message)
		}
	}
	return nil
}

func (tr *TableRepairTask) checkIfSourceOfTruthIsNeeded() bool {
	// Advanced repair plans can encode SOT choices per rule, so skip mandatory SoT when a plan is supplied.
	if strings.TrimSpace(tr.RepairPlanPath) != "" || tr.RepairPlan != nil {
		return false
	}
	if tr.RecoveryMode {
		// in recovery mode we'll auto-select if missing
		return false
	}
	casesNotNeeded := []bool{
		tr.FixNulls,
		tr.Bidirectional,
	}

	for _, skip := range casesNotNeeded {
		if skip {
			return false
		}
	}

	return true
}

func (t *TableRepairTask) ValidateAndPrepare() error {
	success := false
	defer func() {
		if !success {
			t.closePools()
		}
	}()

	if t.ClusterName == "" {
		return fmt.Errorf("cluster_name is required")
	}
	if t.QualifiedTableName == "" {
		return fmt.Errorf("table_name is required")
	}
	if t.DiffFilePath == "" {
		return fmt.Errorf("diff_file_path is required")
	}

	if err := t.checkRepairOptionsCompatibility(); err != nil {
		return fmt.Errorf("repair options are incompatible: %w", err)
	}

	parts := strings.Split(t.QualifiedTableName, ".")
	if len(parts) != 2 {
		return fmt.Errorf("table_name must be in schema.table format, got: %s", t.QualifiedTableName)
	}
	t.Schema = strings.TrimSpace(parts[0])
	t.Table = strings.TrimSpace(parts[1])

	if t.Schema == "" || t.Table == "" {
		return fmt.Errorf("schema and table name parts cannot be empty in %s", t.QualifiedTableName)
	}

	// Reading nodelist is unnecessary since the diff file will contain that info.
	// TODO: Remove this once checks are handled correctly in readClusterInfo
	nodeList, err := utils.ParseNodes(t.Nodes)
	if err != nil {
		return fmt.Errorf("nodes should be a comma-separated list of nodenames. E.g., nodes=\"n1,n2\". Error: %w", err)
	}
	t.NodeList = nodeList

	if err := utils.ReadClusterInfo(t); err != nil {
		return fmt.Errorf("failed to read cluster info: %w", err)
	}

	foundSourceOfTruth := false
	if t.SourceOfTruth != "" {
		for _, nodeInfo := range t.ClusterNodes {
			if name, ok := nodeInfo["Name"].(string); ok && name == t.SourceOfTruth {
				foundSourceOfTruth = true
				break
			}
		}
		if !foundSourceOfTruth {
			return fmt.Errorf("source_of_truth node '%s' not found in cluster '%s' or is not active", t.SourceOfTruth, t.ClusterName)
		}
	}

	diff, err := readDiffResult(t.DiffFilePath)
	if err != nil {
		return err
	}
	t.diff = diff

	diffSchema := strings.TrimSpace(t.diff.summary.Schema)
	diffTable := strings.TrimSpace(t.diff.summary.Table)
	if diffSchema == "" || diffTable == "" {
		return fmt.Errorf("diff file %s is missing schema/table metadata; cannot verify repair target", t.DiffFilePath)
	}
	if diffSchema != t.Schema || diffTable != t.Table {
		return fmt.Errorf("diff file %s was generated for %s.%s but repair target is %s.%s", t.DiffFilePath, diffSchema, diffTable, t.Schema, t.Table)
	}
	if t.diff.summary.TableFilter != "" {
		logger.Info("Diff file was generated with table filter: %s", t.diff.summary.TableFilter)
	}
	if strings.TrimSpace(t.diff.summary.AgainstOrigin) != "" && !t.RecoveryMode {
		return fmt.Errorf("diff file indicates an origin-scoped comparison (--against-origin); re-run table-repair with --recovery-mode (source_of_truth is then optional)")
	}
	if t.checkIfSourceOfTruthIsNeeded() && t.SourceOfTruth == "" {
		return fmt.Errorf("source_of_truth is required unless --fix-nulls, --bidirectional or --repair-plan is specified")
	}

	if strings.TrimSpace(t.RepairPlanPath) != "" {
		if err := t.loadRepairPlan(strings.TrimSpace(t.RepairPlanPath)); err != nil {
			return err
		}
	}

	involvedNodeNames := t.diff.nodes()

	var clusterNodes []map[string]any
	for _, nodeMap := range t.ClusterNodes {
		if len(t.NodeList) > 0 {
			nameVal, _ := nodeMap["Name"].(string)
			if !utils.Contains(t.NodeList, nameVal) {
				continue
			}
		}
		combinedMap := make(map[string]any)
		maps.Copy(combinedMap, nodeMap)
		utils.ApplyDatabaseCredentials(combinedMap, t.Database)
		clusterNodes = append(clusterNodes, combinedMap)
	}

	t.ClusterNodes = clusterNodes

	if strings.TrimSpace(t.diff.summary.AgainstOrigin) != "" && t.RecoveryMode && t.SourceOfTruth == "" {
		failedNode := strings.TrimSpace(t.diff.summary.AgainstOriginResolved)
		if failedNode == "" {
			failedNode = strings.TrimSpace(t.diff.summary.AgainstOrigin)
		}
		if failedNode == "" {
			return fmt.Errorf("recovery-mode requires failed node information in diff summary")
		}
		selected, details, err := t.autoSelectSourceOfTruth(failedNode, involvedNodeNames)
		if err != nil {
			return err
		}
		t.autoSelectedSourceOfTruth = selected
		t.autoSelectionFailedNode = failedNode
		t.autoSelectionDetails = details
		t.SourceOfTruth = selected
		logger.Info("table-repair: recovery-mode selected %s as source_of_truth (failed node: %s)", selected, failedNode)
	}

	// Repair needs these privileges. Perhaps we can pare this down depending
	// on the repair options, but for now we'll keep it as is.
	requiredPrivileges := types.UserPrivileges{
		TableSelect: true,
		TableInsert: true,
		TableUpdate: true,
		TableDelete: true,
	}

	var refCols []string
	var refKey []string
	var refColTypes map[string]string
	var refNode string

	for _, nodeInfo := range t.ClusterNodes {
		nodeName, _ := nodeInfo["Name"].(string)
		if nodeName == t.SourceOfTruth || involvedNodeNames[nodeName] {
			// A repair changes data: every node of the repair must be
			// ready before it starts.
			conn, err := t.takeConn(nodeName, nodeInfo)
			if err != nil {
				return err
			}

			tree, err := queries.GetRelationTree(t.Ctx, conn, t.Schema, t.Table)
			if err != nil {
				return fmt.Errorf("failed to read inheritance tree for %s.%s on node %s: %w", t.Schema, t.Table, nodeName, err)
			}
			if tree == nil {
				return fmt.Errorf("table '%s.%s' not found on node %s", t.Schema, t.Table, nodeName)
			}
			if reason := tree.NoRowsReason(); reason != "" {
				hint := ""
				if tree.Root.RelKind == "v" || tree.Root.RelKind == "m" {
					hint, err = queries.HotTableHint(t.Ctx, conn, t.Schema, t.Table)
					if err != nil {
						return fmt.Errorf("failed to look up the hot table for view %s.%s on node %s: %w", t.Schema, t.Table, nodeName, err)
					}
				}
				return fmt.Errorf("'%s.%s' %s (node %s).%s", t.Schema, t.Table, reason, nodeName, hint)
			}

			cols, colTypes, err := queries.GetColumns(t.Ctx, conn, t.Schema, t.Table)
			if err != nil {
				return fmt.Errorf("failed to get columns for %s.%s on node %s: %w", t.Schema, t.Table, nodeName, err)
			}
			t.Cols = cols
			castTypes, err := queries.GetCastTypes(t.Ctx, conn, t.Schema, t.Table)
			if err != nil {
				return fmt.Errorf("failed to get cast types for %s.%s on node %s: %w", t.Schema, t.Table, nodeName, err)
			}

			pKey, err := queries.GetPrimaryKey(t.Ctx, conn, t.Schema, t.Table)
			if err != nil {
				return fmt.Errorf("failed to get primary key for %s.%s on node %s: %w", t.Schema, t.Table, nodeName, err)
			}
			if len(pKey) == 0 {
				return fmt.Errorf("no primary key found for %s.%s on node %s", t.Schema, t.Table, nodeName)
			}
			t.Key = pKey
			t.SimplePrimaryKey = len(pKey) == 1

			if refCols == nil {
				refCols = cols
				refKey = pKey
				refNode = nodeName
			} else {
				if !slices.Equal(cols, refCols) {
					return fmt.Errorf("table columns differ between nodes %s and %s", refNode, nodeName)
				}
				if !slices.Equal(pKey, refKey) {
					return fmt.Errorf("primary key definition differs between nodes %s and %s", refNode, nodeName)
				}
			}

			if t.ColTypes == nil {
				t.ColTypes = make(map[string]map[string]string)
			}
			t.ColTypes[nodeName] = colTypes
			if t.castTypes == nil {
				t.castTypes = make(map[string]map[string]string)
			}
			t.castTypes[nodeName] = castTypes

			if refColTypes == nil {
				refColTypes = colTypes
			} else if !reflect.DeepEqual(colTypes, refColTypes) {
				return fmt.Errorf("column types differ between nodes %s and %s", refNode, nodeName)
			}

			dbUser, _ := nodeInfo["DBUser"].(string)
			if dbUser == "" {
				dbUser = t.Database.DBUser
			}
			privs, err := queries.CheckUserPrivileges(t.Ctx, conn, dbUser, t.Schema, t.Table)
			if err != nil {
				return fmt.Errorf("failed to check user privileges on node %s: %w", nodeName, err)
			}

			missingPrivs := []string{}
			if !privs.SchemaUsage {
				missingPrivs = append(missingPrivs, "USAGE on schema "+t.Schema)
			}
			if requiredPrivileges.TableSelect && !privs.TableSelect {
				missingPrivs = append(missingPrivs, "SELECT"+privs.SelectHint())
			}
			if requiredPrivileges.TableInsert && !privs.TableInsert {
				missingPrivs = append(missingPrivs, "INSERT")
			}
			if requiredPrivileges.TableUpdate && !privs.TableUpdate {
				missingPrivs = append(missingPrivs, "UPDATE")
			}
			if requiredPrivileges.TableDelete && !privs.TableDelete {
				missingPrivs = append(missingPrivs, "DELETE")
			}

			if len(missingPrivs) > 0 {
				return fmt.Errorf("user '%s' on node '%s' is missing privileges: %s for table %s.%s",
					dbUser, nodeName, strings.Join(missingPrivs, ", "), t.Schema, t.Table)
			}

		}
	}

	if len(involvedNodeNames) == 0 {
		return fmt.Errorf("failed to connect to any relevant node to verify schema or permissions")
	}
	for _, nodeName := range slices.Sorted(maps.Keys(involvedNodeNames)) {
		if t.conns[nodeName] == nil {
			return fmt.Errorf("node %s of the diff is not a node of this repair: it is not an active node of cluster %s or not in the list of nodes",
				nodeName, t.ClusterName)
		}
	}
	// The diff found the rows by its key, so the entries name rows only if
	// the table still has this key.
	if !slices.Equal(t.Key, t.diff.key) {
		return fmt.Errorf("diff result %s was made with the primary key (%s), but %s has the primary key (%s)",
			t.DiffFilePath, strings.Join(t.diff.key, ", "), t.QualifiedTableName, strings.Join(t.Key, ", "))
	}
	if t.SourceOfTruth != "" && t.conns[t.SourceOfTruth] == nil {
		return fmt.Errorf("failed to establish a connection to the source_of_truth node: %s", t.SourceOfTruth)
	}

	if err := t.checkPlanColumns(); err != nil {
		return err
	}
	if err := t.checkCommitTS(); err != nil {
		return err
	}

	// A dry run changes nothing, so it runs next to a repair of the table.
	if !t.DryRun {
		if err := t.claimTable(); err != nil {
			return err
		}
	}

	logger.Debug("Table repair task validated and prepared successfully.")
	success = true
	return nil
}

// takeConn takes the connection to nodeName that the repair keeps until it
// ends. It uses the pool of the node if the repair already has one.
func (t *TableRepairTask) takeConn(nodeName string, nodeInfo map[string]any) (*pgxpool.Conn, error) {
	pool := t.Pools[nodeName]
	if pool == nil {
		var err error
		pool, err = auth.GetClusterNodeConnection(t.Ctx, nodeInfo, t.connOpts())
		if err != nil {
			return nil, fmt.Errorf("failed to connect to node %s: %w", nodeName, err)
		}
		t.Pools[nodeName] = pool
	}
	conn, err := pool.Acquire(t.Ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to node %s: %w", nodeName, err)
	}
	if t.conns == nil {
		t.conns = make(map[string]*pgxpool.Conn)
	}
	t.conns[nodeName] = conn
	// The connection can be idle while the repair prepares the other
	// nodes or works on them, also in a dry run, and the server must not
	// end it: the repair has no other connection to the node.
	if err := claim.KeepSession(t.Ctx, conn); err != nil {
		return nil, fmt.Errorf("node %s: %w", nodeName, err)
	}
	return conn, nil
}

// readsOnlySourceOfTruth reports whether the repair only reads its source of
// truth: it changes the other nodes from it, and no repair plan, fix-nulls or
// bidirectional mode changes rows on it.
func (t *TableRepairTask) readsOnlySourceOfTruth() bool {
	return t.SourceOfTruth != "" && t.RepairPlan == nil && strings.TrimSpace(t.RepairPlanPath) == "" &&
		!t.FixNulls && !t.Bidirectional
}

// claimTable takes the table on every node of the repair. On each node it
// shows its claim in the session of the node and then looks for another
// repair whose claim is in the way. Two repairs that start at the same time
// both show their claims before they look, so at least one of them sees the
// other. The claim reads the table on a source of truth that the repair
// only reads, so several repairs can read it at the same time, and writes it
// on the other nodes. A node where another repair is in the way stops the
// repair with an error that names it; the claims shown before it end when
// the connections close.
func (t *TableRepairTask) claimTable() error {
	for _, nodeName := range slices.Sorted(maps.Keys(t.conns)) {
		conn := t.conns[nodeName]
		oid, found, err := queries.TableOID(t.Ctx, conn, t.Schema, t.Table)
		if err != nil {
			return fmt.Errorf("node %s: %w", nodeName, err)
		}
		if !found {
			return fmt.Errorf("table %s not found on node %s", t.QualifiedTableName, nodeName)
		}
		c := claim.Claim{OID: oid, Read: nodeName == t.SourceOfTruth && t.readsOnlySourceOfTruth()}
		if err := claim.Set(t.Ctx, conn, repairCommand, c, t.claimTag); err != nil {
			return fmt.Errorf("node %s: %w", nodeName, err)
		}
		others, err := claim.Others(t.Ctx, conn, repairCommand, t.claimTag)
		if err != nil {
			return fmt.Errorf("node %s: %w", nodeName, err)
		}
		for _, o := range others {
			if o.Valid && c.SameTable(o.Claim) {
				return &utils.TableBusyError{Node: nodeName, Table: t.QualifiedTableName, Holder: o.Holder()}
			}
		}
	}
	return nil
}

func (t *TableRepairTask) loadRepairPlan(planPath string) error {
	plan, err := planner.LoadRepairPlanFile(planPath)
	if err != nil {
		return fmt.Errorf("load repair plan: %w", err)
	}

	tableKey := fmt.Sprintf("%s.%s", t.Schema, t.Table)
	if _, ok := plan.Tables[tableKey]; !ok {
		return fmt.Errorf("repair plan %s does not include table %s", planPath, tableKey)
	}

	t.RepairPlan = plan
	return nil
}

func (t *TableRepairTask) initialiseReport() *RepairReport {
	report := &RepairReport{
		Changes: make(map[string]any),
	}

	if t.DryRun {
		report.OperationType = "DRY_RUN"
		report.Mode = "DRY_RUN"
	} else {
		report.OperationType = "table-repair"
		report.Mode = "LIVE_RUN"
	}
	now := time.Now()
	report.Timestamp = now.Format("2006-01-02 15:04:05") + fmt.Sprintf(".%03d", now.Nanosecond()/1e6)

	report.SuppliedArgs = map[string]any{
		"cluster_name":     t.ClusterName,
		"diff_file_path":   t.DiffFilePath,
		"repair_plan_path": t.RepairPlanPath,
		"source_of_truth":  t.SourceOfTruth,
		"table_name":       t.QualifiedTableName,
		"dbname":           t.DBName,
		"dry_run":          t.DryRun,
		"quiet":            t.QuietMode,
		"insert_only":      t.InsertOnly,
		"upsert_only":      t.UpsertOnly,
		"fire_triggers":    t.FireTriggers,
		"generate_report":  t.GenerateReport,
		"bidirectional":    t.Bidirectional,
		"recovery_mode":    t.RecoveryMode,
	}

	if t.autoSelectedSourceOfTruth != "" {
		report.Changes["auto_source_of_truth"] = map[string]any{
			"selected":    t.autoSelectedSourceOfTruth,
			"failed_node": t.autoSelectionFailedNode,
			"lsn_probe":   t.autoSelectionDetails,
		}
	}

	dbInfoForReport := t.Database
	dbInfoForReport.DBPassword = ""
	report.DatabaseCredentialsUsed = dbInfoForReport
	return report
}

func writeReportToFile(report *RepairReport) error {
	now := time.Now()
	reportFolder := "reports"
	dateFolderName := now.Format("2006-01-02")
	reportDir := filepath.Join(reportFolder, dateFolderName)

	if err := utils.MkdirAllSecure(reportDir); err != nil {
		return fmt.Errorf("failed to create report directory %s: %w", reportDir, err)
	}

	var fileNamePrefix string
	if report.Mode == "DRY_RUN" {
		fileNamePrefix = "dry_run_report_"
	} else {
		fileNamePrefix = "repair_report_"
	}
	fileNameSuffix := now.Format("150405") + fmt.Sprintf(".%03d", now.Nanosecond()/1e6)
	fileName := fmt.Sprintf("%s%s.json", fileNamePrefix, fileNameSuffix)
	filePath := filepath.Join(reportDir, fileName)

	reportData, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal report to JSON: %w", err)
	}

	if err := utils.WriteFileSecure(filePath, reportData); err != nil {
		return fmt.Errorf("failed to write report to file %s: %w", filePath, err)
	}

	logger.Info("Wrote report to %s", filePath)
	return nil
}

// Run runs the repair and records the task. It returns an error if the repair
// could not run or if any row operation failed; the task status is FAILED
// then. Unless skipValidation is set, it validates the task first.
func (t *TableRepairTask) Run(skipValidation bool) error {
	if !skipValidation {
		if err := t.ValidateAndPrepare(); err != nil {
			return fmt.Errorf("task validation and preparation failed: %w", err)
		}
	}

	defer t.closePools()
	defer t.closeStaleSkipLog()

	start := taskstore.Record{
		SchemaName:   t.Schema,
		TableName:    t.Table,
		DiffFilePath: t.DiffFilePath,
		TaskContext: map[string]any{
			"qualified_table":  t.QualifiedTableName,
			"diff_file":        t.DiffFilePath,
			"repair_plan_path": t.RepairPlanPath,
			"source_of_truth":  t.SourceOfTruth,
			"dry_run":          t.DryRun,
			"insert_only":      t.InsertOnly,
			"upsert_only":      t.UpsertOnly,
			"fire_triggers":    t.FireTriggers,
			"bidirectional":    t.Bidirectional,
			"generate_report":  t.GenerateReport,
		},
	}
	return taskstore.RunTask("table-repair", &t.Task, &t.StoreOptions, start, func() (taskstore.Record, error) {
		err := t.repair()

		result := map[string]any{"dry_run": t.DryRun}
		if t.report != nil {
			result["repair_report"] = t.report
		}
		return taskstore.Record{DiffFilePath: t.DiffFilePath, TaskContext: result}, err
	})
}

// repair runs the repair in the mode that the options of the task select,
// and writes the report if the task has one.
func (t *TableRepairTask) repair() error {
	if t.GenerateReport {
		t.report = t.initialiseReport()
	}

	defer func() {
		if t.GenerateReport && t.report != nil {
			t.report.RunTimeSeconds = time.Since(t.StartedAt).Seconds()
			if err := writeReportToFile(t.report); err != nil {
				logger.Warn("Warning: failed to write repair report: %v", err)
			}
		}
	}()

	list, err := buildOps(t)
	if err != nil {
		return fmt.Errorf("failed to calculate the row operations: %w", err)
	}
	if t.DryRun {
		fmt.Print(t.dryRunOutput(list))
	} else {
		err = t.runRepair(list)
	}
	for _, node := range list.nodes() {
		t.reportNode(node, list)
	}
	return err
}

// castTypesOf returns the cast types of the columns of the table on
// nodeName: the types that a row operation casts a text value to.
func (t *TableRepairTask) castTypesOf(nodeName string) (map[string]string, error) {
	if types, ok := t.castTypes[nodeName]; ok {
		return types, nil
	}
	return nil, fmt.Errorf("could not find cast types for node %s", nodeName)
}

// newComparer returns the comparer of the values of a repair plan for the
// rows of the node pair p. It compares on the first node of the pair that
// repair could connect to, with the types of that node; the checks of the
// task have made sure that the types are the same on every node. A pair
// without such a node gets a comparer that fails only when a rule needs a
// comparison, so a plan without comparisons still runs.
func (t *TableRepairTask) newComparer(p *diffPair) *comparer {
	node := ""
	var types map[string]string
	for _, n := range []string{p.node1, p.node2} {
		if t.compareValues == nil && t.conns[n] == nil {
			continue
		}
		if nt, err := t.castTypesOf(n); err == nil {
			node, types = n, nt
			break
		}
	}
	run := func(cmps []textComparison) ([]bool, error) {
		if node == "" {
			return nil, fmt.Errorf("cannot compare the values of %s: no connection to %s or %s", p.name, p.node1, p.node2)
		}
		if t.compareValues != nil {
			return t.compareValues(node, cmps)
		}
		return t.runComparisonsAsClient(node, cmps)
	}
	return newComparer(types, run)
}

// runComparisonsAsClient decides comparisons on node with the rights of the
// client role, as the row operations do. The plan chooses the operators and
// the types, and an operator or an input function can run code of the
// database, which must not get the rights of the login role. The
// transaction is read-only and is rolled back.
func (t *TableRepairTask) runComparisonsAsClient(node string, cmps []textComparison) ([]bool, error) {
	conn, err := t.connOf(node)
	if err != nil {
		return nil, fmt.Errorf("compare values on %s: %w", node, err)
	}
	tx, err := conn.BeginTx(t.Ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, fmt.Errorf("compare values on %s: %w", node, err)
	}
	defer tx.Rollback(t.Ctx)
	if err := t.setRole(tx, node); err != nil {
		return nil, err
	}
	return runComparisons(t.Ctx, tx, cmps)
}

// runRepair applies the row operations of list on each node. A failed command
// does not stop the other commands; an error that does not come from a row
// stops the repair.
func (t *TableRepairTask) runRepair(list *repairOps) error {
	logger.Info("Starting table repair for %s on cluster %s", t.QualifiedTableName, t.ClusterName)
	t.FailedOps = nil
	t.InDoubtOps = nil
	t.commandSeq = make(map[string]int)
	t.recordConflicts(list)
	for _, node := range list.nodes() {
		if err := t.repairNode(node, list); err != nil {
			return t.finishRepair(list, err)
		}
	}
	return t.finishRepair(list, nil)
}

// repairNode applies the row operations of node: first the deletes, then the
// updates, then the inserts. A delete or an update can free a value of a
// unique key that a later row needs, for example a key that prints in another
// way but is equal for the index: -0 and 0, or 1.5 and 1.50.
func (t *TableRepairTask) repairNode(node string, list *repairOps) error {
	logger.Info("Processing repairs for divergent node: %s", node)
	if n := len(list.of(node, opSkippedDelete)); n > 0 {
		logger.Info("%d rows exist only on %s; deletes are skipped", n, node)
	}
	conn, err := t.connOf(node)
	if err != nil {
		return err
	}
	colTypes, err := t.castTypesOf(node)
	if err != nil {
		return err
	}
	for _, kind := range []string{opDelete, opUpdate, opFixNulls, opInsert} {
		if err = t.applyRows(conn, node, kind, list.of(node, kind), colTypes); err != nil {
			break
		}
	}
	c := list.appliedOn(node)
	logger.Info("Applied on %s: %d inserted, %d updated, %d deleted", node, c.inserted, c.updated, c.deleted)
	return err
}

// rowsOfNode returns the entries of rows for node.
func rowsOfNode(rows []FailedRowOp, node string) []FailedRowOp {
	var out []FailedRowOp
	for _, r := range rows {
		if r.Node == node {
			out = append(out, r)
		}
	}
	return out
}

// reportNode adds the row operations of node to the repair report: the applied
// and the failed ones, or, in a dry run, the ones that a repair would do.
func (t *TableRepairTask) reportNode(node string, list *repairOps) {
	if t.report == nil {
		return
	}
	changes := make(map[string]any)
	for _, f := range []struct {
		applied, dryRun string
		kinds           []string
	}{
		{"inserted_rows", "would_insert", []string{opInsert}},
		{"updated_rows", "would_update", []string{opUpdate, opFixNulls}},
		{"deleted_rows", "would_delete", []string{opDelete}},
	} {
		field, ops := f.dryRun, list.of(node, f.kinds...)
		if !t.DryRun {
			field, ops = f.applied, applied(ops)
		}
		if len(ops) > 0 {
			changes[field] = rowsOf(ops)
		}
	}
	if skipped := list.of(node, opSkippedDelete); len(skipped) > 0 {
		changes["skipped_deletes"] = rowsOf(skipped)
	}
	if t.DryRun {
		var conflicts []map[string]any
		for _, op := range list.of(node, opConflict) {
			conflicts = append(conflicts, map[string]any{"key": t.keyOf(op.row), "reason": op.reason})
		}
		if len(conflicts) > 0 {
			changes["conflicts"] = conflicts
		}
	}
	if failed := rowsOfNode(t.FailedOps, node); len(failed) > 0 {
		changes["failed_rows"] = failed
	}
	if doubt := rowsOfNode(t.InDoubtOps, node); len(doubt) > 0 {
		changes["in_doubt_rows"] = doubt
	}
	if matches := list.ruleMatches(node); len(matches) > 0 {
		changes["rule_matches"] = matches
	}
	if len(changes) > 0 {
		t.report.Changes[node] = changes
	}
}

// finishRepair logs the result of a repair that applied list. It returns an
// error if stopErr stopped the repair or a row operation failed: the status of
// the task comes from this error.
func (t *TableRepairTask) finishRepair(list *repairOps, stopErr error) error {
	runTime := fmt.Sprintf("%.3fs", time.Since(t.StartedAt).Seconds())

	var summary, repaired []string
	var sum opCounts
	for _, node := range list.nodes() {
		c := list.appliedOn(node)
		failed := len(rowsOfNode(t.FailedOps, node))
		if c != (opCounts{}) {
			repaired = append(repaired, node)
		} else if failed == 0 {
			continue
		}
		summary = append(summary, fmt.Sprintf("Node %s: %d inserted, %d updated, %d deleted, %d failed.",
			node, c.inserted, c.updated, c.deleted, failed))
		sum.inserted += c.inserted
		sum.updated += c.updated
		sum.deleted += c.deleted
	}
	t.TaskContext = strings.Join(summary, " ")

	var problems []string
	if stopErr != nil {
		problems = append(problems, stopErr.Error())
	}
	// XXX A repair that ran all its commands but could not apply some rows
	// ends as FAILED, the same as a repair that could not run at all; a
	// caller cannot tell the two cases apart by the status.
	if len(t.FailedOps) > 0 {
		problems = append(problems, fmt.Sprintf("%d row operations failed", len(t.FailedOps)))
	}
	if len(problems) > 0 {
		msg := strings.Join(problems, "; ")
		logger.Error("Repair of %s finished in %s with errors: %s. %s", t.QualifiedTableName, runTime, msg, t.TaskContext)
		t.TaskContext = strings.TrimSpace(msg + ". " + t.TaskContext)
		return fmt.Errorf("repair of %s failed: %s", t.QualifiedTableName, msg)
	}

	if len(repaired) > 0 {
		logger.Info("Repair of %s complete in %s. Nodes %s repaired (%d inserted, %d updated, %d deleted).",
			t.QualifiedTableName, runTime, strings.Join(repaired, ", "), sum.inserted, sum.updated, sum.deleted)
	} else {
		logger.Info("Repair of %s complete in %s. No differences found.", t.QualifiedTableName, runTime)
	}
	return nil
}

// dryRunOutput returns the text that a dry run prints for list.
func (t *TableRepairTask) dryRunOutput(list *repairOps) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "\n######## DRY RUN for table %s ########\n\n", t.QualifiedTableName)

	nodes := list.nodes()
	if len(nodes) == 0 {
		reason := "All nodes are in sync with the source of truth."
		switch {
		case t.FixNulls:
			reason = "No node has a NULL where another node has a value."
		case t.Bidirectional:
			reason = "No node misses a row that another node has."
		case t.RepairPlan != nil:
			reason = "All nodes are in sync according to the repair plan."
		}
		fmt.Fprintf(&sb, "  %s No repairs needed.\n", reason)
	}

	for _, node := range nodes {
		fmt.Fprintf(&sb, "  Node %s: Would INSERT %d rows, UPDATE %d rows and DELETE %d rows.\n",
			node, len(list.of(node, opInsert)), len(list.of(node, opUpdate, opFixNulls)), len(list.of(node, opDelete)))
		if n := len(list.of(node, opSkippedDelete)); n > 0 {
			fmt.Fprintf(&sb, "    Additionally, %d rows exist on %s that are not on %s (deletes skipped).\n", n, node, t.SourceOfTruth)
		}
		if n := len(list.of(node, opConflict)); n > 0 {
			fmt.Fprintf(&sb, "    %d keys get different row operations from different node pairs and would not be repaired.\n", n)
		}
		counts := make(map[string]int)
		for _, rule := range list.ruleMatches(node) {
			counts[rule]++
		}
		var usage []string
		for _, rule := range slices.Sorted(maps.Keys(counts)) {
			usage = append(usage, fmt.Sprintf("%s=%d", rule, counts[rule]))
		}
		if len(usage) > 0 {
			fmt.Fprintf(&sb, "    Rule usage: %s\n", strings.Join(usage, ", "))
		}
	}
	sb.WriteString("\n######## END DRY RUN ########\n")
	return sb.String()
}

// buildOps returns the row operations of the repair in the mode that the
// options of the task select, without the ones that the options exclude.
func buildOps(task *TableRepairTask) (*repairOps, error) {
	build := sourceOfTruthOps
	switch {
	case task.FixNulls:
		build = nullFixOps
	case task.RepairPlan != nil:
		build = planOps
	case task.Bidirectional:
		build = missingRowOps
	}
	list, err := build(task)
	if err != nil {
		return nil, err
	}
	list.limit(task)
	return list, nil
}

// sourceOfTruthOps turns each entry of a node pair with the source of truth
// into a row operation on the other node. A row that both nodes have is an
// update, a row of the source only is an insert, and a row of the target only
// is a delete. Keys that the nodes hold as equal but print in a different way
// are two entries, so they give one insert and one delete of the same row.
func sourceOfTruthOps(task *TableRepairTask) (*repairOps, error) {
	if task.SourceOfTruth == "" {
		return nil, fmt.Errorf("source_of_truth must be set to calculate the row operations")
	}

	list := newRepairOps()
	for _, p := range task.diff.pairs {
		targetNode, ok := p.other(task.SourceOfTruth)
		if !ok {
			continue
		}
		for _, e := range p.entries {
			source, target := e.row1, e.row2
			if task.SourceOfTruth == p.node2 {
				source, target = e.row2, e.row1
			}
			op := &rowOp{node: targetNode, key: e.key, pair: p.name}
			if source == nil {
				op.kind, op.row = opDelete, target.columns
				list.add(op)
				continue
			}
			origin, err := task.originOf(source)
			if err != nil {
				return nil, fmt.Errorf("node %s row %s: %w", task.SourceOfTruth, e.key, err)
			}
			op.kind, op.row, op.origin = writeKind(target != nil), source.columns, origin
			list.add(op)
		}
	}
	return list, nil
}

// missingRowOps gives each node the rows that only the other node of a pair
// has. Rows that both nodes have are not changed.
func missingRowOps(task *TableRepairTask) (*repairOps, error) {
	list := newRepairOps()
	for _, p := range task.diff.pairs {
		for _, e := range p.entries {
			node, source := p.node1, e.row2
			if e.row2 == nil {
				node, source = p.node2, e.row1
			} else if e.row1 != nil {
				continue
			}
			origin, err := task.originOf(source)
			if err != nil {
				return nil, fmt.Errorf("pair %s row %s: %w", p.name, e.key, err)
			}
			list.add(&rowOp{node: node, kind: opInsert, key: e.key, row: source.columns, pair: p.name, origin: origin})
		}
	}
	return list, nil
}

// nullFixOps gives each node the values of the columns that are NULL there and
// not NULL on the other node of a pair. A row operation sets only these
// columns.
func nullFixOps(task *TableRepairTask) (*repairOps, error) {
	list := newRepairOps()
	for _, p := range task.diff.pairs {
		for _, e := range p.entries {
			if e.row1 == nil || e.row2 == nil {
				continue
			}
			for _, side := range []struct {
				node           string
				target, source *diffRow
			}{{p.node1, e.row1, e.row2}, {p.node2, e.row2, e.row1}} {
				row := task.keyOf(side.target.columns)
				for _, col := range task.Cols {
					if side.target.columns[col] == nil && side.source.columns[col] != nil {
						row[col] = side.source.columns[col]
					}
				}
				if len(row) == len(task.Key) {
					continue
				}
				origin, err := task.originOf(side.source)
				if err != nil {
					return nil, fmt.Errorf("pair %s row %s: %w", p.name, e.key, err)
				}
				list.add(&rowOp{node: side.node, kind: opFixNulls, key: e.key, row: row, pair: p.name, origin: origin})
			}
		}
	}
	return list, nil
}

// originOf returns the replication origin of a row of the diff with
// --preserve-origin, and no origin without it.
func (t *TableRepairTask) originOf(row *diffRow) (rowOrigin, error) {
	if !t.PreserveOrigin {
		return rowOrigin{}, nil
	}
	return row.origin()
}

func (t *TableRepairTask) fetchLSNsForNode(pool queries.DBQuerier, failedNode, survivor string) (originLSN *uint64, slotLSN *uint64, err error) {
	spock, err := t.isSpockAvailable(survivor)
	if err != nil {
		return nil, nil, fmt.Errorf("detecting spock on %s: %w", survivor, err)
	}
	var originStr *string
	if spock {
		originStr, err = queries.GetSpockOriginLSNForNode(t.Ctx, pool, failedNode)
	} else {
		originStr, err = queries.GetNativeOriginLSNForNode(t.Ctx, pool, failedNode)
	}
	if err != nil {
		if !spock {
			// Native PG queries may fail if subscription naming doesn't match; treat as no data
			logger.Warn("failed to fetch native origin lsn on %s: %v", survivor, err)
			return nil, nil, nil
		}
		return nil, nil, fmt.Errorf("failed to fetch origin lsn on %s: %w", survivor, err)
	}
	if originStr != nil {
		if val, parseErr := pglogrepl.ParseLSN(*originStr); parseErr == nil {
			tmp := uint64(val)
			originLSN = &tmp
		}
	}

	var slotStr *string
	if spock {
		slotStr, err = queries.GetSpockSlotLSNForNode(t.Ctx, pool, failedNode)
	} else {
		slotStr, err = queries.GetNativeSlotLSNForNode(t.Ctx, pool, failedNode)
	}
	if err != nil {
		if !spock {
			// Native PG queries may fail if subscription naming doesn't match; treat as no data
			logger.Warn("failed to fetch native slot lsn on %s: %v", survivor, err)
			return originLSN, nil, nil
		}
		return originLSN, nil, fmt.Errorf("failed to fetch slot lsn on %s: %w", survivor, err)
	}
	if slotStr != nil {
		if val, parseErr := pglogrepl.ParseLSN(*slotStr); parseErr == nil {
			tmp := uint64(val)
			slotLSN = &tmp
		}
	}

	return originLSN, slotLSN, nil
}

func formatLSN(val *uint64) string {
	if val == nil {
		return ""
	}
	return pglogrepl.LSN(*val).String()
}

func (t *TableRepairTask) autoSelectSourceOfTruth(failedNode string, involved map[string]bool) (string, map[string]map[string]string, error) {
	lsnDetails := make(map[string]map[string]string)

	type candidate struct {
		node string
		val  uint64
	}
	var best *candidate

	for _, nodeInfo := range t.ClusterNodes {
		nodeName, _ := nodeInfo["Name"].(string)
		if nodeName == "" || nodeName == failedNode {
			continue
		}
		if len(involved) > 0 && !involved[nodeName] {
			continue
		}

		pool, err := auth.GetClusterNodeConnection(t.Ctx, nodeInfo, t.connOpts())
		if err != nil {
			logger.Warn("recovery-mode: failed to connect to %s for LSN probe: %v", nodeName, err)
			continue
		}

		// Store pool before fetchLSNsForNode so isSpockAvailable can find it
		if t.Pools[nodeName] == nil {
			t.Pools[nodeName] = pool
		} else {
			pool.Close()
			pool = t.Pools[nodeName]
		}

		originLSN, slotLSN, err := t.fetchLSNsForNode(pool, failedNode, nodeName)
		if err != nil {
			logger.Warn("recovery-mode: failed to fetch LSNs on %s: %v", nodeName, err)
			continue
		}

		lsnDetails[nodeName] = map[string]string{
			"origin_lsn": formatLSN(originLSN),
			"slot_lsn":   formatLSN(slotLSN),
		}

		var candidateVal uint64
		var candidateType string
		if originLSN != nil {
			candidateVal = *originLSN
			candidateType = "origin"
		} else if slotLSN != nil {
			candidateVal = *slotLSN
			candidateType = "slot"
		} else {
			continue
		}

		if best == nil || candidateVal > best.val {
			best = &candidate{node: nodeName, val: candidateVal}
		} else if candidateVal == best.val {
			return "", lsnDetails, fmt.Errorf("nodes %s and %s have identical %s LSNs; specify source_of_truth explicitly", best.node, nodeName, candidateType)
		}
	}

	if best == nil {
		return "", lsnDetails, fmt.Errorf("unable to determine source_of_truth in recovery-mode: no LSNs available for failed node %s", failedNode)
	}

	return best.node, lsnDetails, nil
}

// getOriginLSNForNode fetches the origin LSN for a given origin node from a survivor node.
// If LSN is not available, returns (nil, nil) so callers can gracefully fall back
// to non-origin-preserving repair.
func (t *TableRepairTask) getOriginLSNForNode(originNodeName, survivorNodeName string) (*uint64, error) {
	survivorPool := t.dbOf(survivorNodeName)
	if survivorPool == nil {
		return nil, fmt.Errorf("no connection to survivor node %s", survivorNodeName)
	}

	originLSN, _, err := t.fetchLSNsForNode(survivorPool, originNodeName, survivorNodeName)
	if err != nil {
		logger.Warn("preserve-origin: failed to fetch origin LSN for node %s from survivor %s; falling back to regular repair: %v", originNodeName, survivorNodeName, err)
		return nil, nil
	}

	if originLSN == nil {
		logger.Warn("preserve-origin: origin LSN not available for node %s on survivor %s; falling back to regular repair (timestamps will be current)", originNodeName, survivorNodeName)
		return nil, nil
	}

	return originLSN, nil
}

// resolveOriginLSN returns the LSN for the transactions of the rows of
// origin: the LSN that a survivor node has for the origin node, moved by the
// commit timestamp so that the transactions get different ones. It returns
// nil when the LSN is not available, and the rows are then written without
// their commit timestamp.
func (t *TableRepairTask) resolveOriginLSN(origin rowOrigin, nodeName string) (*uint64, error) {
	// Find a survivor node to fetch LSN from
	var survivorNode string
	for poolNode := range t.conns {
		if poolNode != origin.node && poolNode != nodeName {
			survivorNode = poolNode
			break
		}
	}
	if survivorNode == "" && t.SourceOfTruth != "" && t.SourceOfTruth != origin.node {
		survivorNode = t.SourceOfTruth
	}

	if survivorNode == "" {
		logger.Warn("preserve-origin: no survivor node available to fetch LSN for origin %s, falling back to regular repair", origin.node)
		return nil, nil
	}

	fetchedLSN, err := t.getOriginLSNForNode(origin.node, survivorNode)
	if err != nil {
		return nil, fmt.Errorf("failed to get origin LSN for node %s: %w", origin.node, err)
	}
	if fetchedLSN == nil {
		return nil, nil
	}

	baseLSN := *fetchedLSN
	uniqueLSN := baseLSN + uint64(origin.commitTS.UnixMicro()%1000000)
	return &uniqueLSN, nil
}

// setupReplicationOriginXact sets the origin LSN and the commit timestamp of
// tx. It must run before the row statements of tx.
func (t *TableRepairTask) setupReplicationOriginXact(tx pgx.Tx, originLSN uint64, commitTS time.Time) error {
	lsn := pglogrepl.LSN(originLSN).String()
	if err := queries.SetupReplicationOriginXact(t.Ctx, tx, lsn, &commitTS); err != nil {
		return fmt.Errorf("failed to setup replication origin xact with LSN %s: %w", lsn, err)
	}
	logger.Debug("Set the replication origin of the transaction to LSN %s and commit timestamp %s", lsn, commitTS.Format(time.RFC3339Nano))
	return nil
}
