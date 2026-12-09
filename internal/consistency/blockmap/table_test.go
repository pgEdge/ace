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

package blockmap

import (
	"strings"
	"testing"

	"github.com/pgedge/ace/db/queries"
)

// TestAddNodeRefusesOtherKeyOrder checks that a node whose key collation
// orders values in another way, under the same collation name, is refused.
func TestAddNodeRefusesOtherKeyOrder(t *testing.T) {
	nt := func(order string) *nodeTable {
		return &nodeTable{
			cols:    []string{"id", "v"},
			key:     []string{"id"},
			keyCols: []keyColumn{{name: "id", typ: "text"}},
			orders:  map[string]string{"id": order, "v": "other"},
		}
	}
	info := &tableInfo{schema: "s", table: "t", castTypes: map[string]map[string]string{}, shapes: map[string]queries.TableShape{}}
	if err := info.addNode("n1", nt("default libc en_US.UTF-8")); err != nil {
		t.Fatal(err)
	}
	if err := info.addNode("n2", nt("default libc en_US.UTF-8")); err != nil {
		t.Fatalf("the same order must be accepted: %v", err)
	}
	err := info.addNode("n3", nt("default libc C"))
	if err == nil || !strings.Contains(err.Error(), "ordered in another way on node n3") {
		t.Fatalf("expected an error for another key order, got %v", err)
	}
	// A column outside the key may be ordered in another way.
	other := nt("default libc en_US.UTF-8")
	other.orders["v"] = "changed"
	if err := info.addNode("n4", other); err != nil {
		t.Fatalf("a column outside the key must not matter: %v", err)
	}
}

// TestAddNodeRefusesOtherKeyBase checks that a key column of a domain with
// the same name on each node is refused when the domain has another base
// type on a node.
func TestAddNodeRefusesOtherKeyBase(t *testing.T) {
	nt := func(base string) *nodeTable {
		return &nodeTable{
			cols:      []string{"id", "v"},
			key:       []string{"id"},
			keyCols:   []keyColumn{{name: "id", typ: "public.key_id"}},
			castTypes: map[string]string{"id": base, "v": "text"},
		}
	}
	info := &tableInfo{schema: "s", table: "t", key: []string{"id"}, castTypes: map[string]map[string]string{}, shapes: map[string]queries.TableShape{}}
	if err := info.addNode("n1", nt("bigint")); err != nil {
		t.Fatal(err)
	}
	if err := info.addNode("n2", nt("bigint")); err != nil {
		t.Fatalf("the same base type must be accepted: %v", err)
	}
	err := info.addNode("n3", nt("integer"))
	if err == nil || !strings.Contains(err.Error(), "types or collations of the key") {
		t.Fatalf("expected an error for another base type, got %v", err)
	}
}
