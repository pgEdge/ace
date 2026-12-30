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
	"context"
	"errors"
	"github.com/pgedge/ace/pkg/types"
	"strings"
	"testing"
	"time"
)

var listenTestNodes = []types.Node{{Name: "n1"}, {Name: "n2"}, {Name: "n3"}}

// waitForCancel is a listener that runs until its context is cancelled.
func waitForCancel(ctx context.Context, _ types.Node) error {
	<-ctx.Done()
	return nil
}

// runListenAll runs listenAll in a goroutine and fails the test if it does
// not return in time.
func runListenAll(t *testing.T, ctx context.Context, listen func(context.Context, types.Node) error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- listenAll(ctx, listenTestNodes, listen) }()
	select {
	case err := <-done:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("listenAll did not return")
		return nil
	}
}

// The error of one node stops the listeners of the other nodes, and
// listenAll returns the error with the name of the node.
func TestListenAllStopsOnNodeError(t *testing.T) {
	stopErr := errors.New("replica identity is FULL")
	err := runListenAll(t, context.Background(), func(ctx context.Context, ni types.Node) error {
		if ni.Name == "n2" {
			return stopErr
		}
		return waitForCancel(ctx, ni)
	})
	if !errors.Is(err, stopErr) {
		t.Fatalf("got %v, want %v", err, stopErr)
	}
	if !strings.Contains(err.Error(), "node n2") {
		t.Errorf("the error does not name the node: %v", err)
	}
}

// A cancel of the context, as by a signal, stops all listeners with no
// error.
func TestListenAllStopsOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(50*time.Millisecond, cancel)
	if err := runListenAll(t, ctx, waitForCancel); err != nil {
		t.Fatalf("got %v, want no error", err)
	}
}
