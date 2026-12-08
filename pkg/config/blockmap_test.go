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

package config

import (
	"strings"
	"testing"
)

func TestBlockMapNames(t *testing.T) {
	var empty BlockMapConfig
	if got := empty.SchemaName(); got != DefaultBlockMapSchema {
		t.Errorf("SchemaName() = %q, want %q", got, DefaultBlockMapSchema)
	}
	if got := empty.Publication(); got != DefaultBlockMapPublication {
		t.Errorf("Publication() = %q, want %q", got, DefaultBlockMapPublication)
	}
	if got := empty.Slot(); got != DefaultBlockMapSlot {
		t.Errorf("Slot() = %q, want %q", got, DefaultBlockMapSlot)
	}

	set := BlockMapConfig{Schema: " s ", PublicationName: "p", SlotName: "sl"}
	if set.SchemaName() != "s" || set.Publication() != "p" || set.Slot() != "sl" {
		t.Errorf("names = %q, %q, %q; want s, p, sl", set.SchemaName(), set.Publication(), set.Slot())
	}
}

func TestBlockMapNamesCannotChangeOnReload(t *testing.T) {
	cur := &Config{}
	next := &Config{BlockMap: BlockMapConfig{SlotName: "other"}}
	err := checkStoredNames(cur, next)
	if err == nil || !strings.Contains(err.Error(), "blockmap.slot_name") {
		t.Fatalf("checkStoredNames = %v, want an error about blockmap.slot_name", err)
	}
	// An empty name and the default name are the same name.
	next = &Config{BlockMap: BlockMapConfig{SlotName: DefaultBlockMapSlot}}
	if err := checkStoredNames(cur, next); err != nil {
		t.Fatalf("checkStoredNames = %v, want nil", err)
	}
}
