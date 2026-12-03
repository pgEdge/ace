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

package common

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/pgedge/ace/pkg/types"
)

// TestTableBusyError checks the sentinel, the exit code and the message of
// the error of a busy table.
func TestTableBusyError(t *testing.T) {
	holder := &types.TableHolder{
		Host:       "h1",
		ACEVersion: "3.1.0",
		Command:    "mtree update",
		StartedAt:  time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC),
		BackendPID: 1234,
	}
	err := fmt.Errorf("error during merkle tree update: %w",
		&TableBusyError{Node: "n1", Table: "public.t1", Holder: holder})

	if !errors.Is(err, ErrTableBusy) {
		t.Fatalf("errors.Is(err, ErrTableBusy) is false for %v", err)
	}
	var withCode interface{ ExitCode() int }
	if !errors.As(err, &withCode) || withCode.ExitCode() != ExitTableBusy {
		t.Fatalf("the exit code of %v is not %d", err, ExitTableBusy)
	}
	msg := err.Error()
	for _, want := range []string{
		"public.t1", "node n1", "mtree update on host h1", "ACE 3.1.0",
		"started 2026-12-03T10:00:00Z", "backend PID 1234",
		`"SELECT pg_terminate_backend(1234)" on node n1`,
	} {
		if !strings.Contains(msg, want) {
			t.Errorf("message %q does not contain %q", msg, want)
		}
	}
}

// TestTableBusyErrorUnknownHolder checks the message when nothing is
// known about the holder.
func TestTableBusyErrorUnknownHolder(t *testing.T) {
	msg := (&TableBusyError{Node: "n2", Table: "public.t1"}).Error()
	if !strings.Contains(msg, "an unknown process") {
		t.Errorf("message %q does not say that the holder is unknown", msg)
	}
	if strings.Contains(msg, "pg_terminate_backend") {
		t.Errorf("message %q gives a HINT without a PID", msg)
	}

	msg = (&TableBusyError{Node: "n2", Table: "public.t1", Holder: &types.TableHolder{BackendPID: 77}}).Error()
	for _, want := range []string{"an ACE command, backend PID 77", "pg_terminate_backend(77)"} {
		if !strings.Contains(msg, want) {
			t.Errorf("message %q does not contain %q", msg, want)
		}
	}
}
