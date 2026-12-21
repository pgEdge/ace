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
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
)

// TestResyncPlan checks the starts that a resync adds and removes, and the
// blocks that it makes dirty.
func TestResyncPlan(t *testing.T) {
	k := func(v string) []string { return []string{v} }
	own := [][]string{nil, k("c"), k("m")}
	ref := [][]string{nil, k("a"), k("b"), k("c"), k("m"), k("p")}
	add, remove, clear, ok := resyncPlan(own, ref)
	if !ok || !reflect.DeepEqual(add, [][]string{k("a"), k("b"), k("p")}) || remove != nil ||
		!reflect.DeepEqual(clear, [][]string{nil, k("m")}) {
		t.Fatalf("resyncPlan of a list one split behind gave %v, %v, %v, %v", add, remove, clear, ok)
	}
	// The rows of a removed block go to the kept block before it.
	own = [][]string{nil, k("a"), k("c"), k("m")}
	ref = [][]string{nil, k("c"), k("x")}
	add, remove, clear, ok = resyncPlan(own, ref)
	if !ok || !reflect.DeepEqual(add, [][]string{k("x")}) || !reflect.DeepEqual(remove, [][]string{k("a"), k("m")}) ||
		!reflect.DeepEqual(clear, [][]string{k("c"), nil}) {
		t.Fatalf("resyncPlan with extra starts gave %v, %v, %v, %v", add, remove, clear, ok)
	}
	add, remove, clear, ok = resyncPlan(ref, ref)
	if !ok || add != nil || remove != nil || clear != nil {
		t.Fatalf("resyncPlan of equal lists gave %v, %v, %v", add, remove, clear)
	}
	if _, _, _, ok := resyncPlan([][]string{k("a")}, ref); ok {
		t.Fatalf("a list without the open start must be refused")
	}
}

// TestUnfinishedSplit checks that only block lists one split apart count
// as an unfinished split, and that the check of the generations then names
// the nodes behind and asks for listen or update.
func TestUnfinishedSplit(t *testing.T) {
	g := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	g2 := g.Add(time.Second)
	other := g.Add(-time.Second)
	lists := []nodeList{
		{node: "n1", found: true, gen: g2, prev: &g},
		{node: "n2", found: true, gen: g},
		{node: "n3", found: true, gen: g2, prev: &g},
	}
	if ref, behind := unfinishedSplit(lists); ref != 0 || !reflect.DeepEqual(behind, []int{1}) {
		t.Fatalf("unfinishedSplit gave %d, %v", ref, behind)
	}
	err := oneGeneration(lists, "public.t")
	if !errors.Is(err, ErrNotOnAllNodes) || !strings.Contains(err.Error(), "did not finish on node(s) n2") ||
		!strings.Contains(err.Error(), "blockmap listen or blockmap update finishes it") {
		t.Fatalf("oneGeneration gave %v", err)
	}
	lists[1].gen = other
	if _, got := unfinishedSplit(lists); got != nil {
		t.Fatalf("block lists two steps apart gave %v", got)
	}
	if err := oneGeneration(lists, "public.t"); !strings.Contains(err.Error(), "run blockmap build public.t again") {
		t.Fatalf("oneGeneration gave %v", err)
	}
	built := []nodeList{{node: "n1", found: true, gen: g2}, {node: "n2", found: true, gen: g}}
	if _, got := unfinishedSplit(built); got != nil {
		t.Fatalf("two builds gave %v", got)
	}
}
