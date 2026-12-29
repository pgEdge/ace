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
	"cmp"
	"fmt"
	"maps"
	"reflect"
	"slices"
)

// Kinds of row operations.
const (
	opInsert = "insert"
	opUpdate = "update"
	opDelete = "delete"
	// opFixNulls sets the columns of a row that are NULL on the node to the
	// values of the other node.
	opFixNulls = "update_nulls"
	// opConflict marks a key that is not changed on the node, because two
	// node pairs gave different row operations for it.
	opConflict = "conflict"
	// opSkippedDelete marks a row that a repair without --insert-only and
	// --upsert-only would delete.
	opSkippedDelete = "skipped_delete"
)

// opState says what happened to a row operation.
type opState int

const (
	// opPending is a row operation that was not tried, or that failed.
	opPending opState = iota
	opApplied
	// opStale is a row operation that the stale check of a repair plan
	// refused.
	opStale
)

// rowOp is one row operation of a repair: what the repair does with the row
// of a key on a node.
type rowOp struct {
	node string
	kind string
	// key is the key text of the row.
	key string
	// row holds values by column: the row to write, the key and the columns
	// to set for a NULL fix, or the row that the diff saw on the node for a
	// delete. Several operations can share it, so it must not be changed.
	row map[string]any
	// pair is the node pair of the diff that gave the row operation. A NULL
	// fix with columns from several node pairs names all of them.
	pair string
	// origin is the replication origin of the row that gave the values. It is
	// set only with --preserve-origin.
	origin rowOrigin
	// rule is the name of the rule of the repair plan that gave the row
	// operation, and stale its stale check, or nil if the rule has none.
	rule  string
	stale *planStaleCheck
	// reason says why the key is a conflict.
	reason string
	state  opState
}

// writeKind returns the kind of the row operation that writes a row to a
// node: an update if the node has the row, an insert if it does not.
func writeKind(onNode bool) string {
	if onNode {
		return opUpdate
	}
	return opInsert
}

// repairOps is the list of the row operations of a repair. A key has at most
// one row operation on a node.
//
// With more than two nodes, several node pairs can give a row operation for
// one key on one node. The diffs of the pairs are taken at different times,
// so the pairs can see different rows. If their row operations are not the
// same, the key is a conflict: repair does not change it on this node and
// reports it as a failed row.
type repairOps struct {
	// byNode holds the row operations by node name and key text.
	byNode map[string]map[string]*rowOp
}

// newRepairOps returns an empty list.
func newRepairOps() *repairOps {
	return &repairOps{byNode: make(map[string]map[string]*rowOp)}
}

// add adds op to the list. If the key already has a row operation on the
// node, the two become one if they are the same, and a conflict if not.
func (r *repairOps) add(op *rowOp) {
	prev := r.byNode[op.node][op.key]
	switch {
	case prev == nil:
		if r.byNode[op.node] == nil {
			r.byNode[op.node] = make(map[string]*rowOp)
		}
		r.byNode[op.node][op.key] = op
	case prev.kind == opConflict:
	case prev.kind != op.kind:
		prev.conflict(op, fmt.Sprintf("different row operations for this key: %s and %s", prev.kind, op.kind))
	case op.kind == opFixNulls:
		prev.mergeNullFix(op)
	case op.kind != opDelete && !reflect.DeepEqual(prev.row, op.row):
		prev.conflict(op, fmt.Sprintf("different rows to %s for this key", op.kind))
	default:
		prev.merge(op)
	}
}

// conflict makes op a conflict with other, the row operation of another node
// pair for the same key and node.
func (op *rowOp) conflict(other *rowOp, what string) {
	op.kind = opConflict
	op.reason = fmt.Sprintf("node pairs %s and %s give %s", op.pair, other.pair, what)
}

// merge takes from other, the same row operation of another node pair, what
// op does not have. A row has no origin on the node where it was written, but
// it has one on the nodes that received it by replication, so two pairs can
// give equal rows with and without an origin. Both write the same values, so
// the origin is right for op, even if op is a custom row. A rule and its stale
// check stay together.
func (op *rowOp) merge(other *rowOp) {
	if op.origin.node == "" {
		op.origin = other.origin
	}
	if op.stale == nil {
		op.rule, op.stale = other.rule, other.stale
	}
}

// mergeNullFix adds the columns of other, the NULL fix of another node pair
// for the same row. Two values for one column are a conflict. If the two
// fixes set different columns and their rows have different origins, the
// update has no origin, because it can have only one. So an update never has
// an origin whose rows do not give all its values.
func (op *rowOp) mergeNullFix(other *rowOp) {
	if reflect.DeepEqual(op.row, other.row) {
		op.merge(other)
		return
	}
	for _, col := range slices.Sorted(maps.Keys(other.row)) {
		if v, ok := op.row[col]; ok && !reflect.DeepEqual(v, other.row[col]) {
			op.conflict(other, fmt.Sprintf("different values for the NULL in column %s of this key", col))
			return
		}
	}
	op.row = maps.Clone(op.row)
	maps.Copy(op.row, other.row)
	op.pair += ", " + other.pair
	if op.origin != other.origin {
		op.origin = rowOrigin{}
	}
}

// nodes returns the names of the nodes that have row operations, sorted.
func (r *repairOps) nodes() []string {
	var out []string
	for node, ops := range r.byNode {
		if len(ops) > 0 {
			out = append(out, node)
		}
	}
	slices.Sort(out)
	return out
}

// of returns the row operations of the kinds on node, in the byte order of
// their keys, so that every run of the same diff has them in the same order.
func (r *repairOps) of(node string, kinds ...string) []*rowOp {
	var out []*rowOp
	for _, op := range r.byNode[node] {
		if slices.Contains(kinds, op.kind) {
			out = append(out, op)
		}
	}
	slices.SortFunc(out, func(a, b *rowOp) int { return cmp.Compare(a.key, b.key) })
	return out
}

// ruleMatches returns, by key text, the names of the rules of the repair plan
// that gave the row operations on node. A row that the stale check refused is
// not in the result.
func (r *repairOps) ruleMatches(node string) map[string]string {
	out := make(map[string]string)
	for key, op := range r.byNode[node] {
		if op.rule != "" && op.state != opStale {
			out[key] = op.rule
		}
	}
	return out
}

// limit drops the row operations that the options of the task exclude. It must
// run after all node pairs gave their row operations: an update that is
// dropped earlier cannot be a conflict with a delete or an insert of the same
// key, and the option would add a change that repair does not do without it.
// --insert-only excludes the updates. Without a repair plan, --insert-only
// and --upsert-only also exclude the deletes, which stay in the list as
// skipped.
func (r *repairOps) limit(t *TableRepairTask) {
	for _, ops := range r.byNode {
		maps.DeleteFunc(ops, func(_ string, op *rowOp) bool {
			return t.InsertOnly && op.kind == opUpdate
		})
		for _, op := range ops {
			if op.kind == opDelete && t.RepairPlan == nil && (t.InsertOnly || t.UpsertOnly) {
				op.kind = opSkippedDelete
			}
		}
	}
}

// groupByOrigin groups ops by the origin and the commit timestamp of their
// rows, because one transaction can have only one of each. It keeps the order
// of ops inside a group.
func groupByOrigin(ops []*rowOp) map[rowOrigin][]*rowOp {
	groups := make(map[rowOrigin][]*rowOp)
	for _, op := range ops {
		groups[op.origin] = append(groups[op.origin], op)
	}
	return groups
}

// sortedOrigins returns the origins of groups in a fixed order: by origin
// node, then by commit timestamp.
func sortedOrigins(groups map[rowOrigin][]*rowOp) []rowOrigin {
	return slices.SortedFunc(maps.Keys(groups), func(a, b rowOrigin) int {
		return cmp.Or(cmp.Compare(a.node, b.node), a.commitTS.Compare(b.commitTS))
	})
}

// rowsOf returns the rows of ops.
func rowsOf(ops []*rowOp) []map[string]any {
	out := make([]map[string]any, len(ops))
	for i, op := range ops {
		out[i] = op.row
	}
	return out
}

// applied returns the row operations of ops that were applied.
func applied(ops []*rowOp) []*rowOp {
	var out []*rowOp
	for _, op := range ops {
		if op.state == opApplied {
			out = append(out, op)
		}
	}
	return out
}

// opCounts are numbers of rows by what happened to them.
type opCounts struct {
	inserted, updated, deleted int
}

// appliedOn returns the numbers of the rows that were changed on node.
func (r *repairOps) appliedOn(node string) opCounts {
	var c opCounts
	for _, op := range r.byNode[node] {
		if op.state != opApplied {
			continue
		}
		switch op.kind {
		case opInsert:
			c.inserted++
		case opUpdate, opFixNulls:
			c.updated++
		case opDelete:
			c.deleted++
		}
	}
	return c
}
