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
	"context"
	"strings"
	"testing"
)

// The text of a bound type that a build creates must read back the same from
// the catalog; otherwise every tree would be refused as built with other
// bound types. A char(n) or bit(n) key gets bounds without a length, a
// domain the base type with the collation of the domain, and a column
// COLLATE wins over the collation of its domain.
func TestBoundTypesReadBackAsCreated(t *testing.T) {
	pool := rangesTestPool(t)
	ctx := context.Background()
	for _, sql := range []string{
		`CREATE DOMAIN ace_ranges_test.dkey AS text COLLATE "C"`,
		`CREATE DOMAIN ace_ranges_test.dplain AS text`,
		`CREATE TABLE ace_ranges_test.t_kbound (
			a char(8) COLLATE "C",
			b bit(16),
			c varchar(20),
			d ace_ranges_test.dkey,
			e ace_ranges_test.dplain COLLATE "C",
			f numeric(10, 2),
			PRIMARY KEY (a, b, c, d, e, f))`,
	} {
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	key := []string{"a", "b", "c", "d", "e", "f"}
	castTypes, err := GetCastTypes(ctx, pool, "ace_ranges_test", "t_kbound")
	if err != nil {
		t.Fatal(err)
	}
	collations, err := GetCollations(ctx, pool, "ace_ranges_test", "t_kbound")
	if err != nil {
		t.Fatal(err)
	}
	want, err := KeyBoundTypes(key, castTypes, collations)
	if err != nil {
		t.Fatal(err)
	}
	expected := []string{
		`bpchar COLLATE pg_catalog."C"`,
		`"bit"`,
		`character varying COLLATE pg_catalog."default"`,
		`text COLLATE pg_catalog."C"`,
		`text COLLATE pg_catalog."C"`,
		`numeric`,
	}
	for i := range key {
		if want[i] != expected[i] {
			t.Errorf("bound type of %s: %q, want %q", key[i], want[i], expected[i])
		}
	}

	attrs := make([]string, len(key))
	for i, k := range key {
		attrs[i] = k + " " + want[i]
	}
	for _, sql := range []string{
		`CREATE TYPE ace_ranges_test.t_kbound_key AS (` + strings.Join(attrs, ", ") + `)`,
		`CREATE TABLE ace_ranges_test.t_kbound_tree (range_start ` + want[0] + `, range_end ` + want[0] + `)`,
		`CREATE TABLE ace_ranges_test.t_kbound_old (range_start character, range_end character)`,
		`CREATE TABLE ace_ranges_test.t_kbound_ktree (range_start ace_ranges_test.t_kbound_key, range_end text)`,
	} {
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}

	// The attributes of the key type read back in key order.
	got, err := GetBoundTypes(ctx, pool, "ace_ranges_test.t_kbound_key")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(key) {
		t.Fatalf("key type has %d attributes, want %d", len(got), len(key))
	}
	for i, k := range key {
		if got[i] != (BoundType{Column: k, Type: want[i]}) {
			t.Errorf("key type attribute %d reads back as %v, want %s %q", i+1, got[i], k, want[i])
		}
	}

	got, err = GetBoundTypes(ctx, pool, "ace_ranges_test.t_kbound_tree")
	if err != nil {
		t.Fatal(err)
	}
	if boundTypeOf(got, "range_start") != want[0] {
		t.Errorf("range_start reads back as %q, want %q", boundTypeOf(got, "range_start"), want[0])
	}

	// A bound column of type character is character(1), not the bpchar that
	// a build makes for a char(n) key.
	got, err = GetBoundTypes(ctx, pool, "ace_ranges_test.t_kbound_old")
	if err != nil {
		t.Fatal(err)
	}
	if boundTypeOf(got, "range_start") == want[0] {
		t.Errorf("a character(1) bound column reads back as the bound type %q", want[0])
	}

	// A bound column of the key type reads back as the text of the key type,
	// and a bound column of another type does not.
	keyText, err := GetTypeText(ctx, pool, `"ace_ranges_test"."t_kbound_key"`)
	if err != nil {
		t.Fatal(err)
	}
	got, err = GetBoundTypes(ctx, pool, "ace_ranges_test.t_kbound_ktree")
	if err != nil {
		t.Fatal(err)
	}
	if keyText == "" || boundTypeOf(got, "range_start") != keyText {
		t.Errorf("a bound column of the key type reads back as %q, the key type as %q", boundTypeOf(got, "range_start"), keyText)
	}
	if boundTypeOf(got, "range_end") == keyText {
		t.Errorf("a text bound column reads back as the key type %q", keyText)
	}
	keyText, err = GetTypeText(ctx, pool, "ace_ranges_test.no_such_type")
	if err != nil {
		t.Fatal(err)
	}
	if keyText != "" {
		t.Errorf("a type that does not exist gives %q, want an empty text", keyText)
	}

	got, err = GetBoundTypes(ctx, pool, "ace_ranges_test.no_such_relation")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Errorf("a relation that does not exist gives %v, want no columns", got)
	}
}

// boundTypeOf returns the bound type of column in types, or an empty text.
func boundTypeOf(types []BoundType, column string) string {
	for _, b := range types {
		if b.Column == column {
			return b.Type
		}
	}
	return ""
}
