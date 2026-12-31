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
	"fmt"
	"slices"
	"testing"
	"time"

	planner "github.com/pgedge/ace/internal/consistency/repair/plan"
	"github.com/stretchr/testify/require"
)

// opNames returns the row operations of list as sorted "node kind key" texts.
func opNames(list *repairOps) []string {
	var out []string
	for node, ops := range list.byNode {
		for key, op := range ops {
			out = append(out, node+" "+op.kind+" "+key)
		}
	}
	slices.Sort(out)
	return out
}

// threeNodeTask returns a repair of a diff of three nodes with the rows of one
// key. A nil row is a row that the node does not have.
func threeNodeTask(n1, n2, n3 *diffRow) *TableRepairTask {
	task := NewTableRepairTask()
	task.Schema, task.Table = "public", "t"
	task.Key = []string{"id"}
	task.Cols = []string{"id", "a", "b"}
	task.SimplePrimaryKey = true
	pair := func(node1, node2 string, row1, row2 *diffRow) *diffPair {
		return &diffPair{name: node1 + "/" + node2, node1: node1, node2: node2,
			entries: []diffEntry{{key: "1", row1: row1, row2: row2}}}
	}
	task.diff = &diffInput{key: task.Key}
	if n1 != nil || n2 != nil {
		task.diff.pairs = append(task.diff.pairs, pair("n1", "n2", n1, n2))
	}
	if n1 != nil || n3 != nil {
		task.diff.pairs = append(task.diff.pairs, pair("n1", "n3", n1, n3))
	}
	return task
}

// testRow returns a row of key 1 with the origin that the diff has for it.
func testRow(a, b any, origin string) *diffRow {
	return &diffRow{
		columns: map[string]any{"id": "1", "a": a, "b": b},
		meta:    map[string]any{"node_origin": origin, "commit_ts": "2026-01-01T00:00:00Z"},
	}
}

// TestRowOrigin checks which rows of a diff result have a replication origin
// and what repair reads from their metadata.
func TestRowOrigin(t *testing.T) {
	const ts = "2024-01-01T12:00:00.123456Z"
	for _, tc := range []struct {
		name string
		meta map[string]any
		want rowOrigin
		err  string
	}{
		{"no metadata", nil, rowOrigin{}, ""},
		{"no origin", map[string]any{"node_origin": nil, "commit_ts": ts}, rowOrigin{}, ""},
		{"written on the node", map[string]any{"node_origin": "local", "commit_ts": ts}, rowOrigin{}, ""},
		{"replicated", map[string]any{"node_origin": "n3", "commit_ts": ts}, rowOrigin{node: "n3", commitTS: time.Date(2024, 1, 1, 12, 0, 0, 123456000, time.UTC)}, ""},
		{"no commit timestamp", map[string]any{"node_origin": "n3", "commit_ts": nil}, rowOrigin{node: "n3"}, ""},
		{"text that is not a timestamp", map[string]any{"node_origin": "n3", "commit_ts": "today"}, rowOrigin{}, "parse commit timestamp"},
		{"number", map[string]any{"node_origin": "n3", "commit_ts": 1704067200.0}, rowOrigin{}, "unsupported commit timestamp type"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := (&diffRow{meta: tc.meta}).origin()
			if tc.err != "" {
				require.ErrorContains(t, err, tc.err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

// TestGroupByOrigin checks that rows with the same origin and commit timestamp
// are one group that keeps their order, and that the groups have a fixed
// order.
func TestGroupByOrigin(t *testing.T) {
	first := rowOrigin{node: "n2", commitTS: time.Unix(1, 0).UTC()}
	second := rowOrigin{node: "n2", commitTS: time.Unix(2, 0).UTC()}
	other := rowOrigin{node: "n1", commitTS: second.commitTS}

	ops := []*rowOp{{key: "1", origin: first}, {key: "2", origin: second}, {key: "3", origin: first}, {key: "4", origin: other}, {key: "5"}}
	groups := groupByOrigin(ops)
	require.Equal(t, map[rowOrigin][]*rowOp{
		first:  {ops[0], ops[2]},
		second: {ops[1]},
		other:  {ops[3]},
		{}:     {ops[4]},
	}, groups)
	require.Equal(t, []rowOrigin{{}, other, first, second}, sortedOrigins(groups))
}

// TestOneOperationPerKey checks what the list keeps when two node pairs give
// a row operation for one key on one node.
func TestOneOperationPerKey(t *testing.T) {
	a := map[string]any{"id": 1, "v": "a"}
	b := map[string]any{"id": 1, "v": "b"}
	op := func(pair, kind string, row map[string]any) *rowOp {
		return &rowOp{node: "n2", kind: kind, key: "1", row: row, pair: pair}
	}

	tests := []struct {
		name   string
		ops    []*rowOp
		kind   string
		reason string
	}{
		{"same update from two pairs",
			[]*rowOp{op("n1/n2", opUpdate, a), op("n2/n3", opUpdate, map[string]any{"id": 1, "v": "a"})},
			opUpdate, ""},
		{"deletes with other rows",
			[]*rowOp{op("n1/n2", opDelete, a), op("n2/n3", opDelete, b)},
			opDelete, ""},
		{"update and insert",
			[]*rowOp{op("n1/n2", opUpdate, a), op("n2/n3", opInsert, a)},
			opConflict, "node pairs n1/n2 and n2/n3 give different row operations for this key: update and insert"},
		{"updates with other rows",
			[]*rowOp{op("n1/n2", opUpdate, a), op("n2/n3", opUpdate, b)},
			opConflict, "node pairs n1/n2 and n2/n3 give different rows to update for this key"},
		{"delete and insert, then a third pair",
			[]*rowOp{op("n1/n2", opDelete, a), op("n2/n3", opInsert, b), op("n2/n4", opInsert, b)},
			opConflict, "node pairs n1/n2 and n2/n3 give different row operations for this key: delete and insert"},
		{"two NULL fixes that merge, then a third with another value",
			[]*rowOp{op("n1/n2", opFixNulls, map[string]any{"id": 1, "a": "x"}),
				op("n2/n3", opFixNulls, map[string]any{"id": 1, "b": "y"}),
				op("n2/n4", opFixNulls, map[string]any{"id": 1, "b": "z"})},
			opConflict, "node pairs n1/n2, n2/n3 and n2/n4 give different values for the NULL in column b of this key"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			list := newRepairOps()
			for _, op := range tc.ops {
				list.add(op)
			}
			require.Equal(t, []string{"n2 " + tc.kind + " 1"}, opNames(list))
			require.Equal(t, tc.reason, list.byNode["n2"]["1"].reason)
		})
	}

	task := &TableRepairTask{}
	task.Key = []string{"id"}
	list := newRepairOps()
	list.add(op("n1/n2", opUpdate, a))
	list.add(op("n2/n3", opInsert, a))
	task.report = &RepairReport{Changes: map[string]any{}}
	task.recordConflicts(list)
	task.reportNode("n2", list)
	want := []FailedRowOp{{
		Node:      "n2",
		Operation: opConflict,
		Key:       map[string]any{"id": 1},
		Reason:    "node pairs n1/n2 and n2/n3 give different row operations for this key: update and insert",
	}}
	require.Equal(t, want, task.FailedOps)
	require.Equal(t, want, task.report.Changes["n2"].(map[string]any)["failed_rows"])
}

// TestSameRowWithAndWithoutOrigin checks two pairs that give the same row,
// written on n2 and replicated to n3. Only the row of n3 has an origin. This
// is one row operation with that origin, in any order of the pairs.
func TestSameRowWithAndWithoutOrigin(t *testing.T) {
	origin := rowOrigin{node: "n2", commitTS: time.Unix(1, 0).UTC()}
	row := map[string]any{"id": "1"}
	written := rowOp{node: "n1", kind: opInsert, key: "1", row: row, pair: "n1/n2"}
	replicated := rowOp{node: "n1", kind: opInsert, key: "1", row: row, pair: "n1/n3", origin: origin}
	for _, ops := range [][]rowOp{{written, replicated}, {replicated, written}} {
		list := newRepairOps()
		list.add(&ops[0])
		list.add(&ops[1])
		require.Equal(t, []string{"n1 insert 1"}, opNames(list))
		require.Equal(t, origin, list.byNode["n1"]["1"].origin)
	}
}

// TestRuleOfMergedStaleCheck checks two node pairs that delete the same row of
// n1 by different rules of a repair plan, and only one rule has a stale check.
// The row operation has that check and the name of its rule, in any order of
// the pairs.
func TestRuleOfMergedStaleCheck(t *testing.T) {
	noStale := false
	plan := &planner.RepairPlanFile{Tables: map[string]planner.RepairTablePlan{"public.t": {Rules: []planner.RepairRule{
		{Name: "unchecked", DiffTypes: []string{"missing_on_n2"}, Action: planner.RepairPlanAction{Type: planner.RepairActionDelete}},
		{Name: "checked", DiffTypes: []string{"row_mismatch"}, Action: planner.RepairPlanAction{Type: planner.RepairActionDelete, AllowStaleRepairs: &noStale}},
	}}}}
	row, other := testRow("x", nil, "local"), testRow("y", nil, "local")
	for _, task := range []*TableRepairTask{threeNodeTask(row, nil, other), threeNodeTask(row, other, nil)} {
		task.RepairPlan = plan
		list, err := planOps(task)
		require.NoError(t, err)
		op := list.byNode["n1"]["1"]
		require.Equal(t, opDelete, op.kind)
		require.NotNil(t, op.stale)
		require.Equal(t, "row_mismatch", op.stale.diffType)
		require.Equal(t, "checked", op.rule)
	}
}

// TestPlanOriginOfWrittenRow checks that a row operation of a repair plan
// has the origin of the row that gives the values, not of the row that the
// target has, and that a custom row has none.
func TestPlanOriginOfWrittenRow(t *testing.T) {
	origins := func(action *planner.RepairPlanAction, preserve bool) map[string]string {
		task := threeNodeTask(testRow("old", nil, "n3"), testRow("new", nil, "local"), nil)
		task.diff.pairs = task.diff.pairs[:1]
		task.PreserveOrigin = preserve
		task.RepairPlan = &planner.RepairPlanFile{Tables: map[string]planner.RepairTablePlan{"public.t": {DefaultAction: action}}}
		list, err := planOps(task)
		require.NoError(t, err)
		out := map[string]string{}
		for _, node := range list.nodes() {
			out[node] = list.byNode[node]["1"].origin.node
		}
		return out
	}
	require.Equal(t, map[string]string{"n1": ""}, origins(&planner.RepairPlanAction{Type: planner.RepairActionKeepN2}, true))
	require.Equal(t, map[string]string{"n2": "n3"}, origins(&planner.RepairPlanAction{Type: planner.RepairActionKeepN1}, true))
	require.Equal(t, map[string]string{"n2": ""}, origins(&planner.RepairPlanAction{Type: planner.RepairActionKeepN1}, false))
	require.Equal(t, map[string]string{"n1": "", "n2": ""}, origins(&planner.RepairPlanAction{Type: planner.RepairActionCustom,
		CustomHelpers: &planner.CustomHelperSpec{CoalescePriority: []string{"n1"}}}, true))
}

// TestLimitOps checks which row operations the options exclude: with a repair
// plan, --insert-only keeps the deletes.
func TestLimitOps(t *testing.T) {
	limited := func(insertOnly, upsertOnly bool, plan *planner.RepairPlanFile) []string {
		list := newRepairOps()
		for key, kind := range map[string]string{"1": opInsert, "2": opUpdate, "3": opDelete} {
			list.add(&rowOp{node: "n1", kind: kind, key: key})
		}
		list.limit(&TableRepairTask{RepairOptions: RepairOptions{InsertOnly: insertOnly, UpsertOnly: upsertOnly}, RepairPlan: plan})
		return opNames(list)
	}
	plan := &planner.RepairPlanFile{}
	require.Equal(t, []string{"n1 delete 3", "n1 insert 1", "n1 update 2"}, limited(false, false, nil))
	require.Equal(t, []string{"n1 insert 1", "n1 skipped_delete 3"}, limited(true, false, nil))
	require.Equal(t, []string{"n1 insert 1", "n1 skipped_delete 3", "n1 update 2"}, limited(false, true, nil))
	require.Equal(t, []string{"n1 delete 3", "n1 insert 1"}, limited(true, false, plan))
}

// TestInsertOnlyPlanConflicts checks a repair plan that gives n1 different row
// operations from two or three node pairs. They are a conflict with
// --insert-only too, so the option never adds a delete or an insert.
func TestInsertOnlyPlanConflicts(t *testing.T) {
	old, x, y := testRow("old", "old", "local"), testRow("x", "x", "local"), testRow("y", "y", "local")
	// The plan deletes a row of n1 that the other node of the pair does not
	// have, and writes the row of the other node to n1 in all other cases.
	plan := &planner.RepairPlanFile{Tables: map[string]planner.RepairTablePlan{"public.t": {
		Rules:         []planner.RepairRule{{DiffTypes: []string{"missing_on_n2"}, Action: planner.RepairPlanAction{Type: planner.RepairActionDelete}}},
		DefaultAction: &planner.RepairPlanAction{Type: planner.RepairActionKeepN2},
	}}}
	update, otherUpdate := diffEntry{key: "1", row1: old, row2: x}, diffEntry{key: "1", row1: old, row2: y}
	insert, remove := diffEntry{key: "1", row2: x}, diffEntry{key: "1", row1: old}
	conflict := []string{"n1 conflict 1"}
	for _, tc := range []struct {
		name             string
		entries          []diffEntry
		all, insertsOnly []string
	}{
		{"same updates", []diffEntry{update, update}, []string{"n1 update 1"}, nil},
		{"different updates", []diffEntry{update, otherUpdate}, conflict, conflict},
		{"update and insert", []diffEntry{update, insert}, conflict, conflict},
		{"update and delete", []diffEntry{update, remove}, conflict, conflict},
		{"same updates and delete", []diffEntry{update, update, remove}, conflict, conflict},
		{"different updates and delete", []diffEntry{update, otherUpdate, remove}, conflict, conflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for range 2 {
				for insertOnly, want := range map[bool][]string{false: tc.all, true: tc.insertsOnly} {
					task := threeNodeTask(nil, nil, nil)
					for i, e := range tc.entries {
						node := fmt.Sprintf("n%d", i+2)
						task.diff.pairs = append(task.diff.pairs, &diffPair{name: "n1/" + node, node1: "n1", node2: node, entries: []diffEntry{e}})
					}
					task.RepairPlan, task.InsertOnly = plan, insertOnly
					list, err := buildOps(task)
					require.NoError(t, err)
					require.Equal(t, want, opNames(list))
				}
				slices.Reverse(tc.entries)
			}
		})
	}
}

// TestBidirectionalOpsOfThreeNodes checks --bidirectional on a key that n1
// does not have and both other nodes have: n1 gets one insert if the rows are
// the same, and a conflict if they are not. The row was written on n2, so
// only the row of n3 has an origin.
func TestBidirectionalOpsOfThreeNodes(t *testing.T) {
	task := threeNodeTask(nil, testRow("x", nil, "local"), testRow("x", nil, "n2"))
	task.Bidirectional, task.PreserveOrigin = true, true
	list, err := buildOps(task)
	require.NoError(t, err)
	require.Equal(t, []string{"n1 insert 1"}, opNames(list))
	require.Equal(t, "n2", list.byNode["n1"]["1"].origin.node)

	task = threeNodeTask(nil, testRow("x", nil, "local"), testRow("y", nil, "n2"))
	task.Bidirectional = true
	list, err = buildOps(task)
	require.NoError(t, err)
	require.Equal(t, []string{"n1 conflict 1"}, opNames(list))
	require.Equal(t, "node pairs n1/n2 and n1/n3 give different rows to insert for this key", list.byNode["n1"]["1"].reason)

	// A row that both nodes of a pair have is not changed.
	task = threeNodeTask(testRow("x", nil, "local"), testRow("y", nil, "local"), nil)
	task.Bidirectional = true
	list, err = buildOps(task)
	require.NoError(t, err)
	require.Equal(t, []string{"n3 insert 1"}, opNames(list))
}

// TestNullFixesOfThreeNodes checks --fix-nulls for a row of n1 with NULLs that
// n2 and n3 can fill.
func TestNullFixesOfThreeNodes(t *testing.T) {
	fix := func(n1, n2, n3 *diffRow) *rowOp {
		task := threeNodeTask(n1, n2, n3)
		task.FixNulls, task.PreserveOrigin = true, true
		list, err := buildOps(task)
		require.NoError(t, err)
		return list.byNode["n1"]["1"]
	}
	null := testRow(nil, nil, "local")

	// Both rows give the same values, and only one of them has an origin.
	op := fix(null, testRow("x", nil, "local"), testRow("x", nil, "n2"))
	require.Equal(t, opFixNulls, op.kind)
	require.Equal(t, map[string]any{"id": "1", "a": "x"}, op.row)
	require.Equal(t, "n2", op.origin.node)

	// Each node gives one column: one update without an origin, because the
	// origins differ.
	op = fix(null, testRow("x", nil, "n2"), testRow(nil, "y", "n3"))
	require.Equal(t, opFixNulls, op.kind)
	require.Equal(t, map[string]any{"id": "1", "a": "x", "b": "y"}, op.row)
	require.Equal(t, rowOrigin{}, op.origin)
	op = fix(null, testRow("x", nil, "n3"), testRow(nil, "y", "n3"))
	require.Equal(t, "n3", op.origin.node)

	// Two values for one column: the row is not changed, also not in the
	// column that has one value.
	op = fix(null, testRow("x", nil, "local"), testRow("z", "y", "local"))
	require.Equal(t, opConflict, op.kind)
	require.Equal(t, "node pairs n1/n2 and n1/n3 give different values for the NULL in column a of this key", op.reason)

	// A value that is not NULL is not changed.
	require.Nil(t, fix(testRow("w", nil, "local"), testRow("x", nil, "local"), testRow("z", nil, "local")))
}

// TestDryRunOutputAndReport checks that a dry run prints and reports the row
// operations by node in the same form in every mode, and that a dry run
// without row operations says why.
func TestDryRunOutputAndReport(t *testing.T) {
	run := func(task *TableRepairTask) string {
		task.DryRun = true
		task.report = &RepairReport{Changes: map[string]any{}}
		list, err := buildOps(task)
		require.NoError(t, err)
		for _, node := range list.nodes() {
			task.reportNode(node, list)
		}
		return task.dryRunOutput(list)
	}

	task := threeNodeTask(testRow(nil, "b", "local"), testRow("x", nil, "local"), testRow("y", "b", "local"))
	task.FixNulls = true
	out := run(task)
	require.Contains(t, out, "Node n1: Would INSERT 0 rows, UPDATE 0 rows and DELETE 0 rows.\n    1 keys get different row operations")
	require.Contains(t, out, "Node n2: Would INSERT 0 rows, UPDATE 1 rows and DELETE 0 rows.")
	require.Equal(t, map[string]any{
		"n1": map[string]any{"conflicts": []map[string]any{{"key": map[string]any{"id": "1"},
			"reason": "node pairs n1/n2 and n1/n3 give different values for the NULL in column a of this key"}}},
		"n2": map[string]any{"would_update": []map[string]any{{"id": "1", "b": "b"}}},
	}, task.report.Changes)

	task = threeNodeTask(testRow("x", nil, "local"), nil, nil)
	task.diff.pairs = task.diff.pairs[:1]
	task.Bidirectional = true
	require.Contains(t, run(task), "Node n2: Would INSERT 1 rows, UPDATE 0 rows and DELETE 0 rows.")
	require.Equal(t, map[string]any{"n2": map[string]any{"would_insert": []map[string]any{{"id": "1", "a": "x", "b": nil}}}}, task.report.Changes)

	task = threeNodeTask(testRow("x", nil, "local"), testRow("y", nil, "local"), nil)
	task.diff.pairs = task.diff.pairs[:1]
	task.Bidirectional = true
	require.Contains(t, run(task), "No node misses a row that another node has. No repairs needed.")
	require.Empty(t, task.report.Changes)
}

// TestSourceOfTruthIsNeeded checks which modes need a source of truth.
func TestSourceOfTruthIsNeeded(t *testing.T) {
	require.True(t, (&TableRepairTask{}).checkIfSourceOfTruthIsNeeded())
	require.True(t, (&TableRepairTask{RepairOptions: RepairOptions{InsertOnly: true}}).checkIfSourceOfTruthIsNeeded())
	require.False(t, (&TableRepairTask{RepairOptions: RepairOptions{Bidirectional: true}}).checkIfSourceOfTruthIsNeeded())
	require.False(t, (&TableRepairTask{RepairOptions: RepairOptions{FixNulls: true}}).checkIfSourceOfTruthIsNeeded())

	recovery := &TableRepairTask{RepairOptions: RepairOptions{RecoveryMode: true}, diff: &diffInput{}}
	require.True(t, recovery.checkIfSourceOfTruthIsNeeded(), "an ordinary diff does not name the failed node")
	recovery.diff.summary.AgainstOrigin = "n3"
	require.False(t, recovery.checkIfSourceOfTruthIsNeeded())
}
