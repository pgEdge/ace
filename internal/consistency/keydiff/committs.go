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

package keydiff

import (
	"context"
	"fmt"
	"strings"

	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/pkg/logger"
)

// CommitTSTracked reports whether a diff reads the commit timestamps and the
// origins of the rows. It reads them only if track_commit_timestamp is on on
// every node of conns: a report with the timestamps of one side only would
// make this side look newer. If the setting is off on a node, the log gets a
// warning that names the node.
//
// until and againstOrigin are the values of --until and --against-origin, or
// "". These options select rows by commit timestamp or origin, so with the
// setting off they give an error.
func CommitTSTracked[Q queries.DBQuerier](ctx context.Context, conns map[string]Q, until, againstOrigin string) (bool, error) {
	off, err := queries.NodesWithoutCommitTS(ctx, conns)
	if err != nil {
		return false, err
	}
	if len(off) == 0 {
		return true, nil
	}
	nodes := strings.Join(off, ", ")
	var filters []string
	if strings.TrimSpace(until) != "" {
		filters = append(filters, "--until")
	}
	if strings.TrimSpace(againstOrigin) != "" {
		filters = append(filters, "--against-origin")
	}
	if len(filters) > 0 {
		return false, fmt.Errorf("%s cannot be used: it selects rows by commit timestamp or origin, but track_commit_timestamp is off on node(s) %s",
			strings.Join(filters, " and "), nodes)
	}
	logger.Warn("track_commit_timestamp is off on node(s) %s: the diff does not read the commit timestamps and the origins of the rows on any node, and commit_ts and node_origin are null in its result", nodes)
	return false, nil
}
