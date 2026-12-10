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
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgproto3"
)

// fakeReplConn is a replConn that returns msgs in order, and a read error
// when no message is left. It records the calls of the client.
type fakeReplConn struct {
	msgs  []pgproto3.BackendMessage
	calls []string
}

func (c *fakeReplConn) ReceiveMessage(ctx context.Context) (pgproto3.BackendMessage, error) {
	if len(c.msgs) == 0 {
		return nil, errors.New("connection lost")
	}
	msg := c.msgs[0]
	c.msgs = c.msgs[1:]
	return msg, nil
}

func (c *fakeReplConn) SendStatus(ctx context.Context, pos pglogrepl.LSN) error {
	c.calls = append(c.calls, fmt.Sprintf("status %s", pos))
	return nil
}

func (c *fakeReplConn) SendCopyDone() error {
	c.calls = append(c.calls, "copydone")
	return nil
}

func (c *fakeReplConn) Close(ctx context.Context) error {
	c.calls = append(c.calls, "close")
	return nil
}

// keepalive returns a keepalive message of the server that asks for a
// reply.
func keepalive() *pgproto3.CopyData {
	data := make([]byte, 18)
	data[0] = pglogrepl.PrimaryKeepaliveMessageByteID
	data[17] = 1
	return &pgproto3.CopyData{Data: data}
}

// recordAfter returns a function for the after argument of endAndClose
// that records its call in c.
func recordAfter(c *fakeReplConn) func() error {
	return func() error {
		c.calls = append(c.calls, "after")
		return nil
	}
}

// requireCalls fails the test unless c recorded exactly the calls want.
func requireCalls(t *testing.T, c *fakeReplConn, want ...string) {
	t.Helper()
	if !slices.Equal(c.calls, want) {
		t.Fatalf("calls = %v, want %v", c.calls, want)
	}
}

// TestEndAndClose checks the normal end of a stream: a last status update,
// then CopyDone and no status update after it, the messages of the server
// dropped without a reply up to ReadyForQuery, and nothing read after
// ReadyForQuery.
func TestEndAndClose(t *testing.T) {
	extra := &pgproto3.CopyData{Data: []byte{'w'}}
	c := &fakeReplConn{msgs: []pgproto3.BackendMessage{
		keepalive(),
		&pgproto3.CopyData{Data: []byte{'w'}},
		&pgproto3.CopyDone{},
		&pgproto3.CommandComplete{CommandTag: []byte("COPY 0")},
		&pgproto3.ReadyForQuery{TxStatus: 'I'},
		extra,
	}}
	endAndClose(c, 100, recordAfter(c))
	requireCalls(t, c, "status 0/64", "copydone", "after", "close")
	if len(c.msgs) != 1 || c.msgs[0] != extra {
		t.Fatalf("messages left = %v, want only the message after ReadyForQuery", c.msgs)
	}
}

// TestEndAndCloseReadError checks that a read error before ReadyForQuery
// closes the connection without the work after a normal end.
func TestEndAndCloseReadError(t *testing.T) {
	c := &fakeReplConn{msgs: []pgproto3.BackendMessage{&pgproto3.CopyData{Data: []byte{'w'}}}}
	endAndClose(c, 100, recordAfter(c))
	requireCalls(t, c, "status 0/64", "copydone", "close")
}
