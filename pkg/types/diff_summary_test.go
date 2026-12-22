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

package types

import (
	"encoding/json"
	"strings"
	"testing"
)

// TestDiffSummaryCommitTS checks that a summary without the field counts as
// made with the timestamps, and that false is written and read as false.
func TestDiffSummaryCommitTS(t *testing.T) {
	var old DiffSummary
	if err := json.Unmarshal([]byte(`{"schema": "public"}`), &old); err != nil {
		t.Fatal(err)
	}
	if !old.HasCommitTS() {
		t.Fatal("a summary without commit_ts_tracked must count as true")
	}
	for _, want := range []bool{true, false} {
		raw, err := json.Marshal(DiffSummary{CommitTSTracked: &want})
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(raw), `"commit_ts_tracked":`) {
			t.Fatalf("%v is not written: %s", want, raw)
		}
		var got DiffSummary
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatal(err)
		}
		if got.HasCommitTS() != want {
			t.Fatalf("%v is read as %v", want, got.HasCommitTS())
		}
	}
}
