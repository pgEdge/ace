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
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
)

// TestDropRepeatedUpdates checks that one change per key of a table is
// kept, in the order of the first change of each key.
func TestDropRepeatedUpdates(t *testing.T) {
	pk := &tableKey{}
	ch := func(op, key string) cdcMsg {
		return cdcMsg{operation: op, schema: "public", table: "t", pkey: pk, key: []string{key}}
	}
	in := []cdcMsg{ch("UPDATE", "1"), ch("INSERT", "2"), ch("UPDATE", "1"), ch("DELETE", "2")}
	got := dropRepeatedUpdates(in)
	if len(got) != 2 || got[0].key[0] != "1" || got[1].key[0] != "2" {
		t.Fatalf("got %+v, want one change of key 1 and one of key 2", got)
	}
}

// TestMarkAllOnce checks that a table is marked once, however many
// relation changes ask for it.
func TestMarkAllOnce(t *testing.T) {
	s := &stream{}
	rel := &pglogrepl.RelationMessage{Namespace: "public", RelationName: "t"}
	s.markAll(rel)
	s.markAll(rel)
	if len(s.marks) != 1 {
		t.Fatalf("marks = %+v, want one mark", s.marks)
	}
}

// failingStream returns a continuous stream whose connect always fails and
// counts its calls.
func failingStream(calls *int) *stream {
	return &stream{
		continuous: true,
		retryDelay: time.Hour,
		failed:     make(chan struct{}),
		connect: func(ctx context.Context, start pglogrepl.LSN) (replConn, error) {
			*calls++
			return nil, errors.New("connection refused")
		},
	}
}

// shortContext returns a context that ends after a few seconds, so that a
// reconnect that waits for the retry timer fails the test at once.
func shortContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// TestReconnectStopsOnApplierError checks that reconnect returns the error
// of a failed applier and does not connect.
func TestReconnectStopsOnApplierError(t *testing.T) {
	calls := 0
	s := failingStream(&calls)
	applyErr := errors.New("apply failed")
	s.failErr = applyErr
	close(s.failed)
	if err := s.reconnect(shortContext(t)); !errors.Is(err, applyErr) {
		t.Fatalf("reconnect returned %v, want %v", err, applyErr)
	}
	if calls != 0 {
		t.Fatalf("reconnect connected %d times after the applier failed", calls)
	}
}

// TestReconnectWaitEndsOnApplierError checks that the wait after a failed
// connect ends when the applier fails. The applier fails only after the
// first connect, so reconnect is in the wait at that time.
func TestReconnectWaitEndsOnApplierError(t *testing.T) {
	calls := 0
	s := failingStream(&calls)
	applyErr := errors.New("apply failed")
	attempted := make(chan struct{}, 1)
	inner := s.connect
	s.connect = func(ctx context.Context, start pglogrepl.LSN) (replConn, error) {
		select {
		case attempted <- struct{}{}:
		default:
		}
		return inner(ctx, start)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		<-attempted
		s.failErr = applyErr
		close(s.failed)
	}()
	res := make(chan error, 1)
	go func() { res <- s.reconnect(ctx) }()
	select {
	case err := <-res:
		if !errors.Is(err, applyErr) {
			t.Fatalf("reconnect returned %v, want %v", err, applyErr)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("reconnect still waits after the applier failed")
	}
}

// TestHandleXLogDataParseError checks that a message that cannot be
// parsed, or an XLogData message with no message in it, stops the stream.
func TestHandleXLogDataParseError(t *testing.T) {
	s := &stream{}
	if _, err := s.handleXLogData(context.Background(), []byte{1, 2, 3}); err == nil {
		t.Fatal("a short XLogData message gave no error")
	}
	frame := make([]byte, 24, 25)
	binary.BigEndian.PutUint64(frame[0:], 100)
	binary.BigEndian.PutUint64(frame[8:], 100)
	if _, err := s.handleXLogData(context.Background(), frame); err == nil {
		t.Fatal("an XLogData message without a message gave no error")
	}
	frame = append(frame, 'Z')
	if _, err := s.handleXLogData(context.Background(), frame); err == nil {
		t.Fatal("an unknown logical replication message gave no error")
	}
}

// TestWithOldUnchanged checks that an unchanged value stored out of line
// in the new row takes the text of the old row, and that other values stay.
func TestWithOldUnchanged(t *testing.T) {
	text := func(v string) *pglogrepl.TupleDataColumn {
		return &pglogrepl.TupleDataColumn{DataType: pglogrepl.TupleDataTypeText, Data: []byte(v)}
	}
	toast := &pglogrepl.TupleDataColumn{DataType: pglogrepl.TupleDataTypeToast}
	null := &pglogrepl.TupleDataColumn{DataType: pglogrepl.TupleDataTypeNull}
	newTup := &pglogrepl.TupleData{ColumnNum: 3, Columns: []*pglogrepl.TupleDataColumn{text("110"), toast, toast}}
	oldTup := &pglogrepl.TupleData{ColumnNum: 3, Columns: []*pglogrepl.TupleDataColumn{text("10"), text("bbb"), null}}
	got := withOldUnchanged(newTup, oldTup)
	if string(got.Columns[0].Data) != "110" {
		t.Fatalf("a changed value was replaced: %q", got.Columns[0].Data)
	}
	if got.Columns[1].DataType != pglogrepl.TupleDataTypeText || string(got.Columns[1].Data) != "bbb" {
		t.Fatalf("the unchanged key column did not take the old text: %+v", got.Columns[1])
	}
	if got.Columns[2].DataType != pglogrepl.TupleDataTypeToast {
		t.Fatalf("a column that the old row does not have changed: %+v", got.Columns[2])
	}
	if newTup.Columns[1] != toast {
		t.Fatal("the new row was changed in place")
	}
}

// TestReconnectStopsWithoutSlot checks that a continuous stream ends when
// its slot no longer exists, and does not wait to connect again.
func TestReconnectStopsWithoutSlot(t *testing.T) {
	calls := 0
	s := failingStream(&calls)
	noSlot := &pgconn.PgError{Code: "42704", Message: `replication slot "x" does not exist`}
	s.connect = func(ctx context.Context, start pglogrepl.LSN) (replConn, error) {
		calls++
		return nil, noSlot
	}
	if err := s.reconnect(shortContext(t)); !errors.Is(err, noSlot) {
		t.Fatalf("reconnect returned %v, want the error of the missing slot", err)
	}
	if calls != 1 {
		t.Fatalf("reconnect connected %d times, want 1", calls)
	}
}

// TestReconnectStopsOnChangedLists checks that a continuous stream does not
// connect again when the block lists changed: the stream would continue
// without a block list of a build.
func TestReconnectStopsOnChangedLists(t *testing.T) {
	calls := 0
	s := failingStream(&calls)
	s.connect = func(ctx context.Context, start pglogrepl.LSN) (replConn, error) {
		calls++
		return nil, fmt.Errorf("%w: test", ErrListsChanged)
	}
	if err := s.reconnect(shortContext(t)); !errors.Is(err, ErrListsChanged) {
		t.Fatalf("reconnect returned %v, want %v", err, ErrListsChanged)
	}
	if calls != 1 {
		t.Fatalf("reconnect connected %d times, want 1", calls)
	}
}

// TestReconnectRetriesOnBusySlot checks that a continuous stream waits and
// connects again when another process uses the slot: the stream shows the
// claim s, so that process is not a blockmap command.
func TestReconnectRetriesOnBusySlot(t *testing.T) {
	calls := 0
	s := failingStream(&calls)
	s.retryDelay = time.Millisecond
	s.connect = func(ctx context.Context, start pglogrepl.LSN) (replConn, error) {
		calls++
		return nil, fmt.Errorf("%w: test", ErrSlotBusy)
	}
	if err := s.reconnect(shortContext(t)); err != nil {
		t.Fatalf("reconnect returned %v, want a wait for the next try", err)
	}
	if calls != 1 {
		t.Fatalf("reconnect connected %d times, want 1", calls)
	}
}
