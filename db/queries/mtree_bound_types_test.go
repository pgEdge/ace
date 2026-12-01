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
	"reflect"
	"testing"
)

// A bound type is the cast type of the key column, with COLLATE only for a
// column that has a collation, in key order and not in the order of the
// maps. A key column without a cast type is an error.
func TestKeyBoundTypes(t *testing.T) {
	castTypes := map[string]string{"a": "integer", "b": "text", "c": "bpchar"}
	collations := map[string]string{"b": `pg_catalog."en-x-icu"`, "c": `pg_catalog."C"`}

	got, err := KeyBoundTypes([]string{"b", "a", "c"}, castTypes, collations)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{`text COLLATE pg_catalog."en-x-icu"`, "integer", `bpchar COLLATE pg_catalog."C"`}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %q, want %q", got, want)
	}

	if _, err := KeyBoundTypes([]string{"a", "x"}, castTypes, collations); err == nil {
		t.Error("a key column without a cast type must be an error")
	}
}
