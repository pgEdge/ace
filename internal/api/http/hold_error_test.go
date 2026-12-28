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

package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/pgedge/ace/internal/consistency/mtree"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/types"
)

// TestWritePrepareError checks the status and the body of the answer for a
// busy table, for options that are not valid and for a failed hold.
func TestWritePrepareError(t *testing.T) {
	busy := fmt.Errorf("node n1: %w", &utils.TableBusyError{
		Node:   "n1",
		Table:  "public.t1",
		Holder: &types.TableHolder{Command: "mtree update", Host: "h1", BackendPID: 42},
	})

	rec := httptest.NewRecorder()
	writePrepareError(rec, "test", busy)
	if rec.Code != http.StatusConflict {
		t.Fatalf("busy table: status %d, want 409", rec.Code)
	}
	var body tableBusyResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Error != "table_busy" || body.Node != "n1" || body.Table != "public.t1" ||
		body.Holder == nil || body.Holder.Command != "mtree update" || body.Holder.BackendPID != 42 {
		t.Errorf("unexpected answer: %+v", body)
	}

	rec = httptest.NewRecorder()
	writePrepareError(rec, "test", fmt.Errorf("%w: validation failed: %w", mtree.ErrInvalidTask, errors.New("cluster_name is a required argument")))
	if rec.Code != http.StatusBadRequest {
		t.Errorf("invalid task: status %d, want 400", rec.Code)
	}

	rec = httptest.NewRecorder()
	writePrepareError(rec, "test", fmt.Errorf("%w: %w", errHold, errors.New("failed to get a connection to node n1: user=ace host=10.0.0.1")))
	if rec.Code != http.StatusInternalServerError {
		t.Errorf("connection failure: status %d, want 500", rec.Code)
	}
	// The details of the connection stay in the log.
	if strings.Contains(rec.Body.String(), "10.0.0.1") {
		t.Errorf("the answer of a 500 shows the error: %s", rec.Body.String())
	}
}
