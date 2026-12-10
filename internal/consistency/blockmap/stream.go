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
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/pgedge/ace/pkg/logger"
)

// replConn is a replication connection after START_REPLICATION. Only the
// goroutine that reads the stream uses it.
type replConn interface {
	ReceiveMessage(ctx context.Context) (pgproto3.BackendMessage, error)
	// SendStatus sends a standby status update with pos as the write, flush
	// and apply positions.
	SendStatus(ctx context.Context, pos pglogrepl.LSN) error
	// SendCopyDone sends CopyDone: the client ends the stream.
	SendCopyDone() error
	Close(ctx context.Context) error
}

// pgReplConn is a replConn on a pgconn connection.
type pgReplConn struct {
	conn *pgconn.PgConn
}

func (c pgReplConn) ReceiveMessage(ctx context.Context) (pgproto3.BackendMessage, error) {
	return c.conn.ReceiveMessage(ctx)
}

// SendStatus does not use ctx for the write, so a deadline on the connection
// bounds it. A write that does not end before the deadline returns an error,
// and the stream treats the connection as lost.
func (c pgReplConn) SendStatus(ctx context.Context, pos pglogrepl.LSN) error {
	netConn := c.conn.Conn()
	if err := netConn.SetWriteDeadline(time.Now().Add(statusWriteTimeout)); err != nil {
		return err
	}
	defer netConn.SetWriteDeadline(time.Time{})
	return pglogrepl.SendStandbyStatusUpdate(ctx, c.conn, pglogrepl.StandbyStatusUpdate{WALWritePosition: pos})
}

// SendCopyDone sends CopyDone. The write has the same deadline as the write
// of a standby status update, so a lost connection does not hold the end of
// the stream.
func (c pgReplConn) SendCopyDone() error {
	netConn := c.conn.Conn()
	if err := netConn.SetWriteDeadline(time.Now().Add(statusWriteTimeout)); err != nil {
		return err
	}
	defer netConn.SetWriteDeadline(time.Time{})
	c.conn.Frontend().Send(&pgproto3.CopyDone{})
	return c.conn.Frontend().Flush()
}

func (c pgReplConn) Close(ctx context.Context) error {
	return c.conn.Close(ctx)
}

// endStream ends the stream of c by the protocol, as pg_recvlogical and the
// apply worker of PostgreSQL do: it sends CopyDone and reads the rest of the
// stream up to ReadyForQuery. The server releases the slot before it sends
// ReadyForQuery, so the slot is free when endStream returns nil. The data
// and keepalive messages that come after CopyDone are dropped without a
// reply; the slot does not move, and the server sends every change that no
// status update confirmed again to the next stream.
//
// After CopyDone the server can first send the rest of the transaction that
// it decodes now, so the read as a whole has no time limit. Each message
// must come within endTimeout, or the connection is treated as lost.
func endStream(c replConn) error {
	if err := c.SendCopyDone(); err != nil {
		return fmt.Errorf("failed to send CopyDone: %w", err)
	}
	for {
		ctx, cancel := context.WithTimeout(context.Background(), endTimeout)
		msg, err := c.ReceiveMessage(ctx)
		cancel()
		if err != nil {
			return fmt.Errorf("failed to read the end of the stream: %w", err)
		}
		switch msg := msg.(type) {
		case *pgproto3.ReadyForQuery:
			return nil
		case *pgproto3.ErrorResponse:
			logger.Warn("the server reported an error at the end of the replication stream: %s (SQLSTATE %s)",
				msg.Message, msg.Code)
		}
	}
}

// endAndClose ends the stream of c by the protocol and closes c. If pos is
// not zero, it first sends a last status update with pos; no status update
// follows CopyDone. If a step fails, c is closed as it is, and the slot can
// stay busy until the walsender of c exits.
func endAndClose(c replConn, pos pglogrepl.LSN) {
	var err error
	if pos != 0 {
		err = c.SendStatus(context.Background(), pos)
	}
	if err == nil {
		err = endStream(c)
	}
	if err != nil {
		logger.Warn("could not end the replication connection normally: %v; the slot can stay busy for a short time", err)
	}
	closeConn(c)
}

// closeBroken closes c, whose stream failed. The stream cannot end by the
// protocol, so the slot can stay busy until the walsender of c exits.
func closeBroken(c replConn) {
	logger.Warn("closing the replication connection without a normal end of the stream; " +
		"the slot can stay busy for a short time")
	closeConn(c)
}

// closer is a replication connection that can be closed.
type closer interface {
	Close(ctx context.Context) error
}

// closeConn closes the replication connection c within closeTimeout.
func closeConn(c closer) {
	ctx, cancel := context.WithTimeout(context.Background(), closeTimeout)
	defer cancel()
	c.Close(ctx)
}

// tableRef names a published table whose blocks are all to be marked
// dirty, and its oid.
type tableRef struct {
	schema string
	table  string
	relid  uint32
}

// applyItem is one unit of work for the applier, in stream order. The
// applier marks all blocks of each table in markAll dirty and applies
// changes in one transaction, and then, if end is not zero, makes end
// the applied position.
//
// An item holds whole transactions, or a part of one large transaction.
type applyItem struct {
	markAll []tableRef
	changes []cdcMsg
	// end is the end of the commit record of the last transaction that this
	// item completes, or the drain target. Zero for a part of a transaction.
	end pglogrepl.LSN
}

// queueSize is the number of items that the stream can pass to the applier
// before it waits. Each item has at most one batch of changes.
const queueSize = 4

// statusInterval is the time between two standby status updates. The
// server also asks for an update when it hears nothing for half of
// wal_sender_timeout, and a stream that reads the connection answers at
// once. A stream that waits for the applier does not read the connection
// and answers with the next periodic update, so wal_sender_timeout must be
// longer than statusInterval; its default is 60 seconds.
const statusInterval = 10 * time.Second

// statusWriteTimeout is the longest time that one write of a standby status
// update can take before the connection is treated as lost.
const statusWriteTimeout = 10 * time.Second

// stream reads a logical replication stream and applies its changes to the
// block lists. One goroutine owns the replication connection: it reads the
// messages, decodes them, sends standby status updates, and passes the
// changes in batches to one applier goroutine through a bounded queue. It
// does no work on the block tables, so it can send a status update while an
// apply waits, however long the apply takes.
//
// The stream joins small transactions into one batch, so the applier
// applies many transactions in one transaction. A batch holds only
// complete transactions. The stream passes it to the applier when it and
// the current transaction together reach batchSize changes, when its first
// transaction came window ago, or when a bounded drain has received
// everything up to its target. A transaction with more than batchSize
// changes is passed in parts, after the batch before it.
//
// The position in the status updates is the applied position: the end of
// the commit record of the last transaction that the applier has fully
// applied. It is never ahead of the applied changes. On a reconnect the
// stream starts again from this position.
type stream struct {
	// continuous is false for a bounded drain, which stops at target.
	continuous bool
	target     pglogrepl.LSN
	batchSize  int
	// window is the longest time that a batch waits for more transactions.
	// Zero passes each transaction to the applier at its commit.
	window time.Duration
	// quiet is how long a bounded drain waits for a message before it checks
	// whether it has received everything up to target.
	quiet time.Duration
	// retryDelay is the wait before a new connect after a failed one, in a
	// continuous stream. A bounded drain does not connect again after a
	// failed connect.
	retryDelay time.Duration

	// connect opens a replication connection and starts the stream from
	// start.
	connect func(ctx context.Context, start pglogrepl.LSN) (replConn, error)
	// loadKey returns the primary key of the table of a relation message.
	loadKey func(rel *pglogrepl.RelationMessage) (*tableKey, error)
	// apply does the work of one item. It runs in the applier goroutine.
	apply func(item applyItem) error

	// State of the reading goroutine.
	conn       replConn
	connected  bool
	nextStatus time.Time
	relations  map[uint32]*pglogrepl.RelationMessage
	// tableKeys holds the primary key of each relation in relations. It is
	// read when the relation message comes, before any change of the
	// relation, so a table whose replica identity is not its primary key
	// stops the stream also on a change that needs no key, such as a
	// TRUNCATE. pgoutput sends a new relation message after a change of the
	// table, so the key is read again for it. A nil key means that no table
	// has the name of the relation now, and the changes of the relation are
	// skipped.
	tableKeys map[uint32]*tableKey
	// batch holds the changes of the current transaction that are not passed
	// to the applier yet. A slice passed to the applier is not used again.
	batch []cdcMsg
	// inTx is true between a begin message and its commit message. A bounded
	// drain does not stop in this window: the rest of the transaction is
	// not received yet.
	inTx bool
	// pending is the batch of complete transactions that are not passed to
	// the applier yet: their changes, their number, the last transaction
	// and the end of its commit record, and the time when the first of
	// them came.
	pending      []cdcMsg
	pendingTxns  int
	pendingEnd   pglogrepl.LSN
	pendingSince time.Time
	// marks are the tables whose blocks are all to be marked dirty. They go
	// with the next item passed to the applier.
	marks []tableRef
	// received is the end of the commit record of the last transaction
	// received completely, or the position where the stream started.
	received pglogrepl.LSN
	// sent is the number of items passed to the applier.
	sent uint64

	// Shared with the applier.
	queue    chan applyItem
	applied  atomic.Uint64
	done     atomic.Uint64
	progress chan struct{}
	failed   chan struct{}
	failErr  error
	stop     atomic.Bool
	// recvCtx is the parent of each receive. The applier cancels it when it
	// fails, so the stream does not wait for the next message to see the
	// error.
	recvCtx    context.Context
	cancelRecv context.CancelFunc
}

// appliedLSN returns the applied position.
func (s *stream) appliedLSN() pglogrepl.LSN {
	return pglogrepl.LSN(s.applied.Load())
}

// run streams the changes from start and applies them until the stream
// ends: a bounded drain ends at its target, a continuous stream when ctx is
// cancelled, and both on an error. It returns true when a bounded drain has
// received and applied everything up to its target. When run returns, the
// applier has stopped, the stream has ended by the protocol if its
// connection works, the connection is closed, and the applied position of
// the stream is final.
func (s *stream) run(ctx context.Context, start pglogrepl.LSN) (bool, error) {
	s.relations = make(map[uint32]*pglogrepl.RelationMessage)
	s.tableKeys = make(map[uint32]*tableKey)
	s.applied.Store(uint64(start))
	s.received = start
	s.queue = make(chan applyItem, queueSize)
	s.progress = make(chan struct{}, 1)
	s.failed = make(chan struct{})
	s.recvCtx, s.cancelRecv = context.WithCancel(ctx)
	defer s.cancelRecv()

	applierDone := make(chan struct{})
	go s.runApplier(applierDone)
	defer func() {
		// An apply in progress is not cancelled: the stream waits for it.
		// The items after it are not applied. The status updates never
		// confirmed them, so the server sends them again to the next stream.
		s.stop.Store(true)
		close(s.queue)
		<-applierDone
		if s.conn != nil {
			endAndClose(s.conn, s.appliedLSN())
			s.conn = nil
		}
	}()
	return s.receive(ctx)
}

// statusTimer returns a timer that fires when the next status update is
// due, or nil when there is no connection.
func (s *stream) statusTimer() *time.Timer {
	if s.conn == nil {
		return nil
	}
	return time.NewTimer(time.Until(s.nextStatus))
}

// timerC returns the channel of t, or nil for a nil t. A receive from a nil
// channel waits forever.
func timerC(t *time.Timer) <-chan time.Time {
	if t == nil {
		return nil
	}
	return t.C
}

// sendStatus sends a standby status update with the applied position. On an
// error it closes the connection, and the stream connects again.
func (s *stream) sendStatus(ctx context.Context) {
	pos := s.appliedLSN()
	if err := s.conn.SendStatus(ctx, pos); err != nil {
		logger.Error("standby status update failed: %v", err)
		s.dropConn()
		return
	}
	logger.Debug("Sent standby status update with LSN %s", pos)
	s.nextStatus = time.Now().Add(statusInterval)
}

// dropConn closes the connection after it failed.
func (s *stream) dropConn() {
	closeBroken(s.conn)
	s.conn = nil
}

// closeTimeout limits the close of a replication connection. A close sends
// a last message, and a stalled socket must not hold the stream.
const closeTimeout = 5 * time.Second

// endTimeout is the longest time that the end of a stream waits for one
// message of the server. While the stream ends, a working server sends a
// message or ends the connection at least once in half of
// wal_sender_timeout, which is 30 seconds with the default setting. A node
// or network that is lost without a close of the connection gives a read
// error only after minutes, and a stopped server process gives none.
const endTimeout = time.Minute

// enqueue passes item to the applier. While the queue is full it keeps
// sending status updates. It does not read the connection while it waits:
// that would need a buffer with no bound for the messages of the server.
// So a keepalive that asks for a reply gets it with the next periodic status
// update.
func (s *stream) enqueue(ctx context.Context, item applyItem) error {
	for {
		t := s.statusTimer()
		select {
		case s.queue <- item:
			if t != nil {
				t.Stop()
			}
			s.sent++
			return nil
		case <-s.failed:
			return s.failErr
		case <-ctx.Done():
			return ctx.Err()
		case <-timerC(t):
			s.sendStatus(ctx)
		}
	}
}

// waitApplied waits until the applier has done every item passed to it.
// While it waits it keeps sending status updates. It does not read the
// connection while it waits, so a keepalive that asks for a reply gets it
// with the next periodic status update.
func (s *stream) waitApplied(ctx context.Context) error {
	for s.done.Load() < s.sent {
		t := s.statusTimer()
		select {
		case <-s.progress:
		case <-s.failed:
			return s.failErr
		case <-ctx.Done():
			return ctx.Err()
		case <-timerC(t):
			s.sendStatus(ctx)
		}
		if t != nil {
			t.Stop()
		}
	}
	return nil
}

// reconnect opens a new connection. It first passes the batch of complete
// transactions and the marks to the applier, and waits until the applier
// has done all items: a complete transaction that is not applied would come
// again from the server. The marks are passed also when they come from the
// current transaction. The part of the current transaction that is already
// passed to the applier comes again as well and marks its blocks dirty
// again, which does no harm: block hashes are computed again from the
// table, so no change is lost. reconnect returns the error of the applier
// once the applier has failed, and does not connect again. Some errors of
// a connect end the stream, such as a slot that no longer exists.
func (s *stream) reconnect(ctx context.Context) error {
	if err := s.passPending(ctx); err != nil {
		return err
	}
	if err := s.waitApplied(ctx); err != nil {
		return err
	}
	if err := s.applierError(); err != nil {
		return err
	}
	s.batch = nil
	s.inTx = false
	start := s.appliedLSN()
	if s.connected {
		logger.Info("No connection, trying to reconnect from LSN %s", start)
	}
	conn, err := s.connect(ctx, start)
	if err != nil {
		if s.connectEnds(err) {
			return err
		}
		logger.Error("reconnect failed: %v", err)
		return s.waitRetry(ctx)
	}
	s.conn = conn
	s.connected = true
	s.nextStatus = time.Now().Add(statusInterval)
	s.received = start
	return nil
}

// connectEnds reports whether the error of a connect ends the stream. A
// bounded drain does not connect again. A continuous stream ends when the
// slot no longer exists or the block lists changed. When another process
// uses the slot, it tries again: the stream shows the claim s, so no other
// blockmap command takes the slot.
func (s *stream) connectEnds(err error) bool {
	return !s.continuous || isNoSlotErr(err) || errors.Is(err, ErrListsChanged)
}

// waitRetry waits retryDelay before the next connect. It returns the error
// of the applier if the applier fails while it waits.
func (s *stream) waitRetry(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.failed:
		return s.failErr
	case <-time.After(s.retryDelay):
		return nil
	}
}

// receive is the loop of the reading goroutine.
func (s *stream) receive(ctx context.Context) (bool, error) {
	for {
		reached, err := s.receiveOne(ctx)
		if err != nil {
			return false, err
		}
		if reached {
			return true, s.finish(ctx)
		}
	}
}

// receiveOne does one step of the reading goroutine: it connects, sends a
// status update that is due, passes a batch that is due, or receives and
// handles one message. It returns true when a bounded drain has received
// everything up to its target.
func (s *stream) receiveOne(ctx context.Context) (bool, error) {
	if s.conn == nil {
		return false, s.reconnect(ctx)
	}
	if !time.Now().Before(s.nextStatus) {
		s.sendStatus(ctx)
		return false, nil
	}
	if s.pendingDue() {
		return false, s.passPending(ctx)
	}
	rCtx, cancel := context.WithTimeout(s.recvCtx, s.receiveTimeout())
	msg, err := s.conn.ReceiveMessage(rCtx)
	cancel()
	if err != nil {
		return s.receiveFailed(ctx, err)
	}
	reached, err := s.handle(ctx, msg)
	if err != nil || reached {
		return reached, err
	}
	return false, s.applierError()
}

// receiveTimeout returns how long the next receive may wait: at most until
// the next status update and until the batch is due, so a batch does not
// wait for the next message.
func (s *stream) receiveTimeout() time.Duration {
	timeout := time.Until(s.nextStatus)
	if !s.continuous && timeout > s.quiet {
		timeout = s.quiet
	}
	if s.pendingTxns > 0 {
		if d := time.Until(s.pendingSince.Add(s.window)); d < timeout {
			timeout = d
		}
	}
	return timeout
}

// receiveFailed handles an error of a receive. A timeout is a quiet
// interval; any other error closes the connection, and the stream connects
// again. It returns true when a bounded drain has received everything up to
// its target.
func (s *stream) receiveFailed(ctx context.Context, err error) (bool, error) {
	if ferr := s.applierError(); ferr != nil {
		return false, ferr
	}
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	if pgconn.Timeout(err) || errors.Is(err, context.DeadlineExceeded) {
		return s.drainedOnQuiet(), nil
	}
	logger.Error("ReceiveMessage failed: %v", err)
	s.dropConn()
	return false, nil
}

// drainedOnQuiet reports, after a quiet interval, whether a bounded drain
// has received every change up to its target. Otherwise this is a quiet
// interval while the server decodes a large transaction: proto_version '1'
// sends nothing until the commit is decoded, so silence does not mean that
// the stream is drained. The deadline of ctx bounds the wait.
func (s *stream) drainedOnQuiet() bool {
	if s.continuous || s.inTx || s.received < s.target {
		return false
	}
	logger.Info("Replication stream drained to target LSN %s.", s.target)
	return true
}

// applierError returns the error of the applier once it has failed, or nil.
func (s *stream) applierError() error {
	select {
	case <-s.failed:
		return s.failErr
	default:
		return nil
	}
}

// finish ends a bounded drain that has received everything up to its
// target: it passes the last batch to the applier and waits for the
// applier. The end of the stream confirms the applied position. The changes
// up to the target are already received and the applier applies them
// anyway, so finish waits for the applier also after the deadline of ctx.
// An apply error still stops the drain.
func (s *stream) finish(ctx context.Context) error {
	ctx = context.WithoutCancel(ctx)
	if err := s.passPending(ctx); err != nil {
		return err
	}
	return s.waitApplied(ctx)
}

// handle processes one message of the stream. It returns true when a
// bounded drain has received everything up to its target.
func (s *stream) handle(ctx context.Context, msg pgproto3.BackendMessage) (bool, error) {
	switch msg := msg.(type) {
	case *pgproto3.CopyData:
		return s.handleCopyData(ctx, msg.Data)
	case *pgproto3.ErrorResponse:
		logger.Error("replication stream aborted by server: severity=%s code=%s message=%q detail=%q hint=%q where=%q routine=%q",
			msg.Severity, msg.Code, msg.Message, msg.Detail, msg.Hint, msg.Where, msg.Routine)
		return false, fmt.Errorf("server aborted replication: %s (SQLSTATE %s)", msg.Message, msg.Code)
	default:
		logger.Info("Received unexpected message: %T", msg)
	}
	return false, nil
}

// handleCopyData processes the data of one CopyData message.
func (s *stream) handleCopyData(ctx context.Context, data []byte) (bool, error) {
	if len(data) == 0 {
		return false, nil
	}
	switch data[0] {
	case pglogrepl.PrimaryKeepaliveMessageByteID:
		return s.handleKeepalive(ctx, data[1:])
	case pglogrepl.XLogDataByteID:
		return s.handleXLogData(ctx, data[1:])
	}
	return false, nil
}

// handleKeepalive processes a primary keepalive message.
func (s *stream) handleKeepalive(ctx context.Context, data []byte) (bool, error) {
	pkm, err := pglogrepl.ParsePrimaryKeepaliveMessage(data)
	if err != nil {
		logger.Error("ParsePrimaryKeepaliveMessage failed: %v", err)
		return false, nil
	}
	logger.Debug("Primary Keepalive Message => ServerWALEnd: %s, ServerTime: %s, ReplyRequested: %t", pkm.ServerWALEnd, pkm.ServerTime, pkm.ReplyRequested)
	if pkm.ReplyRequested {
		s.sendStatus(ctx)
	}
	// ServerWALEnd of a logical keepalive is the position up to which the
	// walsender has decoded the WAL of the slot. Every commit before it is
	// decoded, and its changes came before this keepalive. So outside a
	// transaction, nothing that is not received yet is before it. A
	// continuous stream then confirms it once the items before it are
	// applied, as the apply worker of PostgreSQL does: otherwise the slot
	// keeps the WAL while the tables of blockmap do not change and other
	// tables do. A bounded drain stops when it reaches the target; this is
	// the usual case when the tracked tables did not change. A keepalive can
	// come between the changes of a transaction and its commit, so neither
	// happens inside a transaction.
	if s.inTx {
		return false, nil
	}
	if s.continuous {
		return false, s.confirmUpTo(ctx, pkm.ServerWALEnd)
	}
	if pkm.ServerWALEnd < s.target {
		return false, nil
	}
	logger.Info("Server caught up to drain target LSN %s via keepalive; stopping replication stream", s.target)
	return true, s.confirmUpTo(ctx, s.target)
}

// confirmUpTo makes pos the applied position after the items before it are
// applied, if nothing after the received position comes before pos. The
// last batch goes first, so the applied position does not pass its changes
// before they are applied.
func (s *stream) confirmUpTo(ctx context.Context, pos pglogrepl.LSN) error {
	if s.received >= pos {
		return nil
	}
	if err := s.passPending(ctx); err != nil {
		return err
	}
	if err := s.enqueue(ctx, applyItem{end: pos}); err != nil {
		return err
	}
	s.received = pos
	return nil
}

// handleXLogData processes the data of one XLogData message. A message
// that cannot be parsed stops the stream: if it were skipped, a later
// commit could confirm a change that no block was marked for.
func (s *stream) handleXLogData(ctx context.Context, data []byte) (bool, error) {
	xld, err := pglogrepl.ParseXLogData(data)
	if err != nil {
		return false, fmt.Errorf("failed to parse XLogData: %w", err)
	}
	if len(xld.WALData) == 0 {
		return false, fmt.Errorf("XLogData at %s has no message", xld.WALStart)
	}
	logicalMsg, err := pglogrepl.Parse(xld.WALData)
	if err != nil {
		return false, fmt.Errorf("failed to parse a logical replication message at %s: %w", xld.WALStart, err)
	}
	return s.handleLogical(ctx, logicalMsg)
}

// handleLogical processes one pgoutput message.
func (s *stream) handleLogical(ctx context.Context, msg pglogrepl.Message) (bool, error) {
	var err error
	switch msg := msg.(type) {
	case *pglogrepl.BeginMessage:
		s.batch = nil
		s.inTx = true
	case *pglogrepl.CommitMessage:
		return s.handleCommit(ctx, msg)
	case *pglogrepl.RelationMessage:
		err = s.handleRelation(msg)
	case *pglogrepl.TruncateMessage:
		err = s.handleTruncate(msg)
	default:
		err = s.handleRowChange(msg)
	}
	if err != nil {
		return false, err
	}
	return false, s.passLargeBatch(ctx)
}

// handleCommit adds the transaction to the batch, also with no tracked
// changes: then it only moves the position of the batch. The position is
// the end of the commit record. The server sends again every transaction
// whose commit record starts at or after the confirmed position, so the
// start of the commit record would not confirm this transaction.
func (s *stream) handleCommit(ctx context.Context, msg *pglogrepl.CommitMessage) (bool, error) {
	if s.pendingTxns == 0 {
		s.pendingSince = time.Now()
	}
	s.pending = append(s.pending, s.batch...)
	s.pendingTxns++
	s.pendingEnd = msg.TransactionEndLSN
	s.batch = nil
	s.inTx = false
	s.received = msg.TransactionEndLSN
	if !s.continuous && s.received >= s.target {
		logger.Info("Reached drain target LSN %s; stopping replication stream", s.target)
		return true, s.passPending(ctx)
	}
	if s.pendingDue() {
		return false, s.passPending(ctx)
	}
	return false, nil
}

// handleRelation reads the primary key of the table of a relation message.
func (s *stream) handleRelation(msg *pglogrepl.RelationMessage) error {
	pkey, err := s.loadKey(msg)
	if err != nil {
		return err
	}
	s.relations[msg.RelationID] = msg
	s.tableKeys[msg.RelationID] = pkey
	return nil
}

// handleRowChange adds the change of an insert, update or delete message to
// the batch. Other messages are ignored.
func (s *stream) handleRowChange(msg pglogrepl.Message) error {
	switch msg := msg.(type) {
	case *pglogrepl.InsertMessage:
		return s.bufferChange("INSERT", s.relations[msg.RelationID], msg.Tuple)
	case *pglogrepl.UpdateMessage:
		return s.bufferUpdate(msg)
	case *pglogrepl.DeleteMessage:
		return s.bufferChange("DELETE", s.relations[msg.RelationID], msg.OldTuple)
	}
	return nil
}

// bufferUpdate adds the keys of an update to the batch. An update that
// changes the key has the old key too, and the row leaves the block of the
// old key, so both blocks are marked. A key column stored out of line that
// the update does not change has no text in the new row; it takes the text
// from the old key. Without the old key, all blocks of the table are
// marked.
func (s *stream) bufferUpdate(msg *pglogrepl.UpdateMessage) error {
	rel := s.relations[msg.RelationID]
	newTup := msg.NewTuple
	if msg.OldTuple != nil {
		if err := s.bufferChange("UPDATE", rel, msg.OldTuple); err != nil {
			return err
		}
		newTup = withOldUnchanged(msg.NewTuple, msg.OldTuple)
	}
	err := s.bufferChange("UPDATE", rel, newTup)
	if errors.Is(err, errUnchangedKey) {
		logger.Debug("UPDATE of %s.%s without the text of its key; all its blocks will be marked dirty", rel.Namespace, rel.RelationName)
		s.markAll(rel)
		return nil
	}
	return err
}

// withOldUnchanged returns newTup where each unchanged value stored out of
// line takes the text of the same column in oldTup, if oldTup has it. An
// unchanged value is the value of the old row.
func withOldUnchanged(newTup, oldTup *pglogrepl.TupleData) *pglogrepl.TupleData {
	if newTup == nil || oldTup == nil {
		return newTup
	}
	out := &pglogrepl.TupleData{ColumnNum: newTup.ColumnNum, Columns: make([]*pglogrepl.TupleDataColumn, len(newTup.Columns))}
	for i, col := range newTup.Columns {
		out.Columns[i] = col
		if col != nil && col.DataType == pglogrepl.TupleDataTypeToast {
			if old := textColumn(oldTup, i); old != nil {
				out.Columns[i] = old
			}
		}
	}
	return out
}

// textColumn returns column i of tup if it has text, or nil.
func textColumn(tup *pglogrepl.TupleData, i int) *pglogrepl.TupleDataColumn {
	if i >= len(tup.Columns) || tup.Columns[i] == nil || tup.Columns[i].DataType != pglogrepl.TupleDataTypeText {
		return nil
	}
	return tup.Columns[i]
}

// handleTruncate marks every block of each truncated table dirty. pgoutput
// sends a TRUNCATE as one message with the relation OIDs and no row
// changes, so the blocks of the rows cannot be found. All blocks of the
// table are marked dirty instead, and the next rehash hashes the table again
// from its rows. A cascaded truncate lists every published relation that it
// truncates. pgoutput sends the relation messages before this message; an
// unknown relation stops the stream, because its block list would stay
// stale.
func (s *stream) handleTruncate(msg *pglogrepl.TruncateMessage) error {
	for _, relID := range msg.RelationIDs {
		rel, ok := s.relations[relID]
		if !ok {
			return fmt.Errorf("TRUNCATE references unknown relation OID %d; cannot mark its blocks dirty", relID)
		}
		if s.tableKeys[relID] == nil {
			continue
		}
		logger.Info("TRUNCATE decoded for %s.%s: all its blocks will be marked dirty", rel.Namespace, rel.RelationName)
		s.markAll(rel)
	}
	return nil
}

// passLargeBatch passes a large transaction to the applier in parts, so
// memory stays bounded however large the transaction is. proto_version '1'
// sends a transaction only after its commit, so a part of it can be applied
// before its commit message comes. The batch of complete transactions
// before it goes first, with its position.
func (s *stream) passLargeBatch(ctx context.Context) error {
	if s.pendingTxns > 0 && len(s.pending)+len(s.batch) >= s.batchSize {
		if err := s.passPending(ctx); err != nil {
			return err
		}
	}
	if len(s.batch) < s.batchSize {
		return nil
	}
	item := applyItem{markAll: s.marks, changes: dropRepeatedUpdates(s.batch)}
	s.marks = nil
	s.batch = nil
	return s.enqueue(ctx, item)
}

// pendingDue reports whether the first transaction of the batch of complete
// transactions came window ago. The batch never reaches batchSize changes
// by itself: it is passed earlier, when it and the current transaction
// together reach batchSize.
func (s *stream) pendingDue() bool {
	return s.pendingTxns > 0 && time.Since(s.pendingSince) >= s.window
}

// passPending passes the batch of complete transactions and the marks to
// the applier as one item. It does nothing when there is neither.
func (s *stream) passPending(ctx context.Context) error {
	if s.pendingTxns == 0 && len(s.marks) == 0 {
		return nil
	}
	item := applyItem{
		markAll: s.marks,
		changes: dropRepeatedUpdates(s.pending),
		end:     s.pendingEnd,
	}
	s.marks = nil
	s.pending = nil
	s.pendingTxns = 0
	s.pendingEnd = 0
	s.pendingSince = time.Time{}
	return s.enqueue(ctx, item)
}

// bufferChange adds one decoded change to the current batch.
func (s *stream) bufferChange(op string, rel *pglogrepl.RelationMessage, tup *pglogrepl.TupleData) error {
	if rel == nil {
		return fmt.Errorf("%s of a relation with no relation message", op)
	}
	pkey := s.tableKeys[rel.RelationID]
	if pkey == nil {
		return nil
	}
	key, err := keyOfChange(rel, pkey, tup)
	if err != nil {
		return fmt.Errorf("%s on %s.%s: %w", op, rel.Namespace, rel.RelationName, err)
	}
	s.batch = append(s.batch, cdcMsg{
		operation: op,
		schema:    rel.Namespace,
		table:     rel.RelationName,
		pkey:      pkey,
		key:       key,
		relid:     rel.RelationID,
	})
	return nil
}

// runApplier applies the items of the queue one by one, in stream order.
func (s *stream) runApplier(done chan struct{}) {
	defer close(done)
	for item := range s.queue {
		if s.stop.Load() {
			return
		}
		if err := s.applyOne(item); err != nil {
			s.fail(err)
			return
		}
	}
}

// applyOne applies one item and moves the applied position to its end.
func (s *stream) applyOne(item applyItem) error {
	if err := s.apply(item); err != nil {
		return err
	}
	if item.end > s.appliedLSN() {
		s.applied.Store(uint64(item.end))
	}
	s.done.Add(1)
	select {
	case s.progress <- struct{}{}:
	default:
	}
	return nil
}

// fail records the error of the applier and stops the reading goroutine.
func (s *stream) fail(err error) {
	s.failErr = err
	close(s.failed)
	s.cancelRecv()
}

// rowKey names one key of one table with one primary key.
type rowKey struct {
	schema string
	table  string
	pkey   *tableKey
	key    string
}

// dropRepeatedUpdates returns changes with one change per key of a table.
// Every change only marks the block of its key dirty, so one change per
// key is enough. The order of the kept changes does not change. changes is
// not used again by the caller.
func dropRepeatedUpdates(changes []cdcMsg) []cdcMsg {
	seen := make(map[rowKey]bool, len(changes))
	kept := changes[:0]
	for _, c := range changes {
		// A key text has no zero byte: PostgreSQL text cannot hold one.
		k := rowKey{schema: c.schema, table: c.table, pkey: c.pkey, key: strings.Join(c.key, "\x00")}
		if seen[k] {
			continue
		}
		seen[k] = true
		kept = append(kept, c)
	}
	return kept
}

// markAll adds the table of rel to the marks: all its blocks are marked
// dirty with the next item passed to the applier.
func (s *stream) markAll(rel *pglogrepl.RelationMessage) {
	for _, m := range s.marks {
		if m.relid == rel.RelationID {
			return
		}
	}
	s.marks = append(s.marks, tableRef{schema: rel.Namespace, table: rel.RelationName, relid: rel.RelationID})
}
