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

package repair

import (
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/pkg/logger"
)

// commandSize is the largest number of row operations in one command. One
// failed row rolls back all rows of its command, so a larger command saves
// round trips but loses more work to one bad row.
const commandSize = 1000

// maxLoggedKeys is the largest number of keys that the log lists for one
// failed command.
const maxLoggedKeys = 20

// FailedRowOp is a row operation that repair did not apply.
type FailedRowOp struct {
	Node      string         `json:"node"`
	Operation string         `json:"operation"`
	Key       map[string]any `json:"key"`
	Reason    string         `json:"reason"`
	// Command is the number of the command on its node, from 1. The row
	// operations of one command fail together. A conflict is not sent to the
	// node and has the number 0.
	Command int `json:"command"`
}

// rowStatement returns the SQL text and the parameters of one row operation
// of the kind op for row. The parameters are, in this order: the key and the
// columns to set for an update and a NULL fix; all columns for an insert; the
// key for a delete. For an insert, an update and a delete the text is the same
// for all rows of a table, so the server prepares it once for each
// connection. A NULL fix sets only the columns of row outside the key, and
// only where they are still NULL, so that it never writes over a value that
// appeared after the diff. An update, a NULL fix and a delete use ONLY, so
// they never change a row with the same key in an inheritance child.
//
// Every value is sent as text, the output of its type on the node of the
// diff, in a parameter written as $n::type. The server then gives the
// parameter that type and reads the text with the input function of the
// type. $n::text::type must not be used: a type can have its own cast from
// text, and such a cast takes the place of the input function. castTypes
// gives the type without the type modifier; the column then applies its
// modifier when it gets the value, as for any assigned value: a text too
// long for varchar(n) is an error, not a text cut to fit. A key is found by
// the same rule as in the diff: the key of the row must be equal to the key
// value, and both must have the same text, value::text.
func (t *TableRepairTask) rowStatement(op string, row map[string]any, castTypes map[string]string) (string, []any, error) {
	table := pgx.Identifier{t.Schema, t.Table}.Sanitize()
	isKey := make(map[string]bool, len(t.Key))
	for _, k := range t.Key {
		isKey[k] = true
	}
	var cols []string
	switch op {
	case opInsert:
		cols = t.Cols
	case opUpdate:
		cols = append(cols, t.Key...)
		for _, c := range t.Cols {
			if !isKey[c] {
				cols = append(cols, c)
			}
		}
	case opFixNulls:
		cols = append(cols, t.Key...)
		var set []string
		for c := range row {
			if !isKey[c] {
				set = append(set, c)
			}
		}
		sort.Strings(set)
		cols = append(cols, set...)
	case opDelete:
		cols = t.Key
	default:
		return "", nil, fmt.Errorf("unknown row operation %q", op)
	}

	args := make([]any, len(cols))
	params := make([]string, len(cols))
	for i, c := range cols {
		typ, ok := castTypes[c]
		if !ok || typ == "" {
			return "", nil, fmt.Errorf("no type for column %s on the target node", c)
		}
		params[i] = queries.TextParam(i+1, typ)
		if text, ok := valueText(row[c]); ok {
			args[i] = text
		}
	}

	if op == opInsert {
		names := make([]string, len(cols))
		for i, c := range cols {
			names[i] = pgx.Identifier{c}.Sanitize()
		}
		return fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)", table, strings.Join(names, ", "), strings.Join(params, ", ")), args, nil
	}

	where := make([]string, 0, 2*len(t.Key))
	for i, k := range t.Key {
		if args[i] == nil {
			return "", nil, fmt.Errorf("primary key column %s is NULL", k)
		}
		ident := pgx.Identifier{k}.Sanitize()
		where = append(where, fmt.Sprintf("%s = %s", ident, params[i]),
			queries.KeyMatchCond("", k, params[i]))
	}
	if op == opDelete {
		return fmt.Sprintf("DELETE FROM ONLY %s WHERE %s", table, strings.Join(where, " AND ")), args, nil
	}
	set := make([]string, 0, len(cols)-len(t.Key))
	for i, c := range cols[len(t.Key):] {
		ident := pgx.Identifier{c}.Sanitize()
		set = append(set, fmt.Sprintf("%s = %s", ident, params[len(t.Key)+i]))
		if op == opFixNulls {
			where = append(where, ident+" IS NULL")
		}
	}
	if len(set) == 0 {
		return "", nil, fmt.Errorf("table %s has no columns outside the primary key to update", table)
	}
	return fmt.Sprintf("UPDATE ONLY %s SET %s WHERE %s", table, strings.Join(set, ", "), strings.Join(where, " AND ")), args, nil
}

// keyOf returns the key columns of row.
func (t *TableRepairTask) keyOf(row map[string]any) map[string]any {
	key := make(map[string]any, len(t.Key))
	for _, k := range t.Key {
		key[k] = row[k]
	}
	return key
}

// applyRows applies ops, row operations of one kind on node, and marks the
// applied ones. It sends them in commands of at most commandSize rows. Each
// command runs in its own transaction, and each row operation of it must
// change exactly one row. Otherwise the command is rolled back, all its row
// operations are recorded in FailedOps, and the next command runs. Rows of
// one origin go into the same commands, and each command gets the origin of
// its rows.
//
// An error that does not come from a row (the connection, the session or
// transaction setup, the replication origin) stops applyRows: it returns the
// error and does not record the other rows as failed.
func (t *TableRepairTask) applyRows(conn *pgxpool.Conn, node, kind string, ops []*rowOp, colTypes map[string]string) (err error) {
	if len(ops) == 0 {
		return nil
	}
	sessionOrigin := ""
	defer func() {
		if sessionOrigin == "" {
			return
		}
		// The connection shows the claim of the repair and serves the next
		// commands, so it stays open. A replication origin that stays set
		// up in its session would go to those commands, so the repair
		// stops instead.
		if resetErr := queries.ResetReplicationOriginSession(t.Ctx, conn); resetErr != nil && err == nil {
			err = fmt.Errorf("%s on %s: cannot reset the replication origin session: %w", kind, node, resetErr)
		}
	}()

	groups := groupByOrigin(ops)
	if n := len(groups[rowOrigin{}]); n > 0 && t.PreserveOrigin && kind != opDelete {
		logger.Warn("preserve-origin: %s on %s: %d rows have no replication origin in the diff and are written as local changes", kind, node, n)
	}
	for _, origin := range sortedOrigins(groups) {
		// The rows without an origin come first, so the session has no origin
		// for them.
		if origin.node != sessionOrigin {
			if err := t.setSessionOrigin(conn, &sessionOrigin, origin.node); err != nil {
				return fmt.Errorf("%s on %s: %w", kind, node, err)
			}
		}
		for command := range slices.Chunk(groups[origin], commandSize) {
			if err := t.runCommand(conn, node, kind, command, colTypes, origin); err != nil {
				return err
			}
		}
	}
	return nil
}

// setSessionOrigin makes origin the replication origin of the session of
// conn, and creates it if it does not exist.
func (t *TableRepairTask) setSessionOrigin(conn *pgxpool.Conn, current *string, origin string) error {
	if *current != "" {
		if err := queries.ResetReplicationOriginSession(t.Ctx, conn); err != nil {
			return fmt.Errorf("cannot reset the replication origin session: %w", err)
		}
		*current = ""
	}
	name := fmt.Sprintf("node_%s", origin)
	id, err := queries.GetReplicationOriginByName(t.Ctx, conn, name)
	if err != nil {
		return fmt.Errorf("cannot read the replication origin %s: %w", name, err)
	}
	if id == nil {
		if _, err := queries.CreateReplicationOrigin(t.Ctx, conn, name); err != nil {
			return fmt.Errorf("cannot create the replication origin %s: %w", name, err)
		}
	}
	if err := queries.SetupReplicationOriginSession(t.Ctx, conn, name); err != nil {
		return fmt.Errorf("cannot set up the replication origin session %s: %w", name, err)
	}
	*current = origin
	return nil
}

// runCommand runs one command: ops in one transaction. It marks the row
// operations that were applied. If a row of the command failed, every row of
// it is in FailedOps; rows dropped by the stale check are only logged. An
// error in the setup or the end of the transaction does not come from a row;
// runCommand returns it, and records no row. If COMMIT gets no answer from
// the server, the command may or may not be committed: its rows go to
// InDoubtOps, and runCommand returns an error.
func (t *TableRepairTask) runCommand(conn *pgxpool.Conn, node, kind string, ops []*rowOp, colTypes map[string]string, origin rowOrigin) error {
	t.commandSeq[node]++
	cmd := t.commandSeq[node]
	// setupErr wraps an error that does not come from a row; it stops the
	// repair.
	setupErr := func(err error) error {
		return fmt.Errorf("%s command %d on %s: %w", kind, cmd, node, err)
	}
	fail := func(culprit *rowOp, reason string) {
		for _, op := range ops {
			r := reason
			if culprit != nil && op != culprit {
				r = fmt.Sprintf("rolled back with its command: the row %s failed", culprit.key)
			}
			t.FailedOps = append(t.FailedOps, FailedRowOp{Node: node, Operation: kind, Key: t.keyOf(op.row), Reason: r, Command: cmd})
		}
		logFailedCommand(node, kind, ops, reason)
	}

	tx, err := conn.Begin(t.Ctx)
	if err != nil {
		return setupErr(fmt.Errorf("cannot begin a transaction: %w", err))
	}
	defer tx.Rollback(t.Ctx)

	spockActive, err := t.setupTransactionMode(tx, node)
	if err != nil {
		return setupErr(err)
	}
	if !origin.commitTS.IsZero() {
		lsn, err := t.resolveOriginLSN(origin, node)
		if err != nil {
			return setupErr(err)
		}
		if lsn != nil {
			if err := t.setupReplicationOriginXact(tx, *lsn, origin.commitTS); err != nil {
				return setupErr(err)
			}
		}
	}

	// The stale check of a repair plan drops the rows whose target row is
	// newer than the diff, and logs them.
	if ops, err = t.dropStale(tx, node, ops, colTypes); err != nil {
		return setupErr(err)
	}
	if len(ops) == 0 {
		return nil
	}

	b := &pgx.Batch{}
	for _, op := range ops {
		sql, args, err := t.rowStatement(kind, op.row, colTypes)
		if err != nil {
			fail(op, err.Error())
			return nil
		}
		b.Queue(sql, args...)
	}
	// After the first failed statement the server rejects all later ones of
	// the transaction, so only the first failure names the row at fault.
	br := tx.SendBatch(t.Ctx, b)
	var culprit *rowOp
	reason := ""
	for _, op := range ops {
		tag, err := br.Exec()
		if err != nil {
			if !rejectedByServer(err) {
				_ = br.Close()
				return setupErr(err)
			}
			culprit, reason = op, err.Error()
			break
		}
		if n := tag.RowsAffected(); n != 1 {
			culprit, reason = op, fmt.Sprintf("%s changed %d rows, want 1", kind, n)
			break
		}
	}
	// An error that only the end of the batch reports belongs to the command,
	// not to one row of it.
	if err := br.Close(); culprit == nil && err != nil {
		if !rejectedByServer(err) {
			return setupErr(err)
		}
		fail(nil, err.Error())
		return nil
	}
	if culprit != nil {
		fail(culprit, reason)
		return nil
	}

	if spockActive {
		if err := t.disableSpockRepairMode(tx, node); err != nil {
			return setupErr(err)
		}
	}
	if err := tx.Commit(t.Ctx); err != nil {
		// The server rolled the transaction back, for example on a deferred
		// constraint: this is a failure of the rows.
		if rejectedByServer(err) {
			fail(nil, fmt.Sprintf("commit failed: %v", err))
			return nil
		}
		// No answer: the server may have committed before the connection
		// broke, so the rows are neither applied nor failed.
		reason := fmt.Sprintf("the result of the commit is unknown: %v", err)
		for _, op := range ops {
			t.InDoubtOps = append(t.InDoubtOps, FailedRowOp{Node: node, Operation: kind, Key: t.keyOf(op.row), Reason: reason, Command: cmd})
		}
		logFailedCommand(node, kind, ops, reason)
		return setupErr(fmt.Errorf("%s; run table-diff to see the state of its rows", reason))
	}

	for _, op := range ops {
		op.state = opApplied
	}
	return nil
}

// rejectedByServer reports whether err is an answer of the server that a
// statement or the commit failed; the server has then rolled the transaction
// back. Any other error, such as a broken connection or a cancelled context,
// is not about the rows, and during COMMIT it leaves the result unknown.
func rejectedByServer(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) || errors.Is(err, pgx.ErrTxCommitRollback)
}

// logFailedCommand logs a failed command with the keys of its rows. The
// other values of the rows are not logged: they can be large, and they can
// hold data that must not go to a log file.
func logFailedCommand(node, kind string, ops []*rowOp, reason string) {
	var keys []string
	for _, op := range ops[:min(len(ops), maxLoggedKeys)] {
		keys = append(keys, op.key)
	}
	more := ""
	if len(ops) > maxLoggedKeys {
		more = fmt.Sprintf(" and %d more", len(ops)-maxLoggedKeys)
	}
	logger.Error("table-repair: %s of %d rows on %s failed: %s; keys: %s%s",
		kind, len(ops), node, reason, strings.Join(keys, ", "), more)
}

// recordConflicts records the conflicts of the list in FailedOps and logs
// their keys. They are known before any command runs, so they are recorded
// also if a later setup error stops the repair before it reaches their node.
func (t *TableRepairTask) recordConflicts(list *repairOps) {
	for _, node := range list.nodes() {
		conflicts := list.of(node, opConflict)
		if len(conflicts) == 0 {
			continue
		}
		for _, op := range conflicts {
			t.FailedOps = append(t.FailedOps, FailedRowOp{Node: node, Operation: opConflict, Key: t.keyOf(op.row), Reason: op.reason})
		}
		logFailedCommand(node, opConflict, conflicts, "node pairs give different row operations")
	}
}
