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

package cli

import (
	"strings"
	"testing"

	"github.com/pgedge/ace/pkg/config"
)

// TestBlockmapCheckArgs checks how blockmap check reads its arguments: a
// single argument with a dot is a table of the default cluster, also when a
// cluster has a name with a dot, and a single argument without a dot is a
// cluster.
func TestBlockmapCheckArgs(t *testing.T) {
	t.Cleanup(func() { config.Cfg = nil })
	config.Cfg = &config.Config{DefaultCluster: "def"}
	cases := []struct {
		args           []string
		cluster, table string
	}{
		{nil, "def", ""},
		{[]string{"c1"}, "c1", ""},
		{[]string{"public.t1"}, "def", "public.t1"},
		{[]string{"my.prod"}, "def", "my.prod"},
		{[]string{"my.prod", "public.t1"}, "my.prod", "public.t1"},
	}
	for _, c := range cases {
		cluster, table, err := blockmapCheckArgs(c.args)
		if err != nil {
			t.Fatalf("%v: unexpected error: %v", c.args, err)
		}
		if cluster != c.cluster || table != c.table {
			t.Fatalf("%v: got cluster %q and table %q, want %q and %q", c.args, cluster, table, c.cluster, c.table)
		}
	}
	if _, _, err := blockmapCheckArgs([]string{"c1", "public.t1", "extra"}); err == nil {
		t.Fatalf("expected an error for three arguments")
	}

	config.Cfg = &config.Config{}
	_, _, err := blockmapCheckArgs([]string{"public.t1"})
	if err == nil {
		t.Fatalf("expected an error without a default cluster")
	}
	for _, want := range []string{"public.t1", "<table>", "blockmap check"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %q", err.Error(), want)
		}
	}
}
