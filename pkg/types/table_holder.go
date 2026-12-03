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
	"fmt"
	"strings"
	"time"
)

// TableHolder describes the ACE command that holds a table on a node. The
// command writes it on the node when it takes the table, so that another
// ACE process can say who works with the table.
type TableHolder struct {
	Host       string         `json:"host,omitempty"`
	ACEVersion string         `json:"ace_version,omitempty"`
	Command    string         `json:"command,omitempty"`
	Arguments  map[string]any `json:"arguments,omitempty"`
	StartedAt  time.Time      `json:"started_at,omitzero"`
	BackendPID int            `json:"backend_pid,omitempty"`
}

// String describes the holder in one line, for example "mtree update on
// host h1, ACE 3.1.0, started 2026-12-03T10:00:00Z, backend PID 1234". Parts
// that are not known are left out.
func (h *TableHolder) String() string {
	if h == nil {
		return "an unknown process"
	}
	var parts []string
	cmd := h.Command
	if cmd == "" {
		cmd = "an ACE command"
	}
	if h.Host != "" {
		cmd += " on host " + h.Host
	}
	parts = append(parts, cmd)
	if h.ACEVersion != "" {
		parts = append(parts, "ACE "+h.ACEVersion)
	}
	if !h.StartedAt.IsZero() {
		parts = append(parts, "started "+h.StartedAt.UTC().Format(time.RFC3339))
	}
	if h.BackendPID != 0 {
		parts = append(parts, fmt.Sprintf("backend PID %d", h.BackendPID))
	}
	return strings.Join(parts, ", ")
}
