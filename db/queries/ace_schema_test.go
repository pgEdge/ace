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

package queries

import (
	"strings"
	"testing"
)

// TestAceSchemaCommentHasNoQuote checks that the comment of ACE holds no
// quote character: the comment goes into a SQL literal as it is.
func TestAceSchemaCommentHasNoQuote(t *testing.T) {
	if strings.ContainsAny(AceSchemaComment, `'\`) {
		t.Fatalf("AceSchemaComment must not hold a quote or a backslash: %q", AceSchemaComment)
	}
}
