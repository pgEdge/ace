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
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/pgedge/ace/db/queries"
	auth "github.com/pgedge/ace/internal/infra/db"
	"github.com/pgedge/ace/pkg/logger"
)

const (
	// slotPollEvery is how often build checks whether the slot of blockmap
	// is free.
	slotPollEvery = time.Second
	// slotWaitNotice is how often build reports that it waits for the slot.
	slotWaitNotice = 30 * time.Second
)

// slotHold is the slot of blockmap on one node while build holds it. build
// starts a stream of the slot and drops the changes, so no other process
// can read the slot and the slot does not move. point is the position where
// the next stream of the slot starts. failed is true when the stream failed
// before the hold was released; it is set before done is closed.
type slotHold struct {
	slot   string
	conn   *pgconn.PgConn
	point  pglogrepl.LSN
	stop   context.CancelFunc
	done   chan struct{}
	failed bool
}

// warnSlotsInUse warns about each node where a process uses the slot of
// blockmap now. blockmap build waits for such a slot before it stores the
// block list, and does not stop the process.
func (t *Task) warnSlotsInUse(nodes []*nodeState) error {
	for _, n := range nodes {
		pid, err := queries.GetActiveSlotPID(t.Ctx, n.pool, n.slot)
		if err != nil {
			return fmt.Errorf("node %s: %w", n.name, err)
		}
		if pid != nil {
			logger.Warn("node %s: process %d uses slot %s, as blockmap listen does; after the hashing, build waits up to %s "+
				"for the slot to become free; stop blockmap listen to let build finish, and start it again after build",
				n.name, *pid, n.slot, t.SlotWait)
		}
	}
	return nil
}

// holdSlots holds the slot of blockmap on every node. It waits up to
// SlotWait in total for the slots to become free, and reports the wait
// every slotWaitNotice. The caller releases the slots.
func (t *Task) holdSlots(nodes []*nodeState) (map[string]*slotHold, error) {
	holds := map[string]*slotHold{}
	started := time.Now()
	for _, n := range nodes {
		h, err := t.waitForSlot(n, started)
		if err != nil {
			releaseSlots(holds)
			return nil, err
		}
		holds[n.name] = h
	}
	return holds, nil
}

// waitForSlot holds the slot of node n as soon as it is free. The wait
// started at started and ends at started plus SlotWait: the last attempt
// is not later than that.
func (t *Task) waitForSlot(n *nodeState, started time.Time) (*slotHold, error) {
	notice := time.Now().Add(slotWaitNotice)
	for {
		h, pid, err := t.holdSlot(n)
		if h != nil || err != nil {
			return h, err
		}
		holder := "another process"
		if pid != 0 {
			holder = fmt.Sprintf("process %d", pid)
		}
		waited := time.Since(started)
		if waited >= t.SlotWait {
			return nil, fmt.Errorf("node %s: %s did not free slot %s in %s; build stops and stores nothing; "+
				"stop blockmap listen and run build again", n.name, holder, n.slot, t.SlotWait)
		}
		if !time.Now().Before(notice) {
			logger.Info("node %s: waiting for %s to free slot %s (%s of %s); stop blockmap listen to let build finish",
				n.name, holder, n.slot, waited.Round(time.Second), t.SlotWait)
			notice = time.Now().Add(slotWaitNotice)
		}
		select {
		case <-t.Ctx.Done():
			return nil, t.Ctx.Err()
		case <-time.After(min(slotPollEvery, t.SlotWait-waited)):
		}
	}
}

// holdSlot holds the slot of node n if it is free. Otherwise it returns the
// pid of the process that uses the slot, or 0 when it is not known.
func (t *Task) holdSlot(n *nodeState) (*slotHold, int32, error) {
	pid, err := queries.GetActiveSlotPID(t.Ctx, n.pool, n.slot)
	if err != nil {
		return nil, 0, fmt.Errorf("node %s: %w", n.name, err)
	}
	if pid != nil {
		return nil, *pid, nil
	}
	info := t.nodeInfo(n.name)
	if info == nil {
		return nil, 0, fmt.Errorf("node %s is not in the cluster of the task", n.name)
	}
	conn, err := auth.GetReplModeConnectionContext(t.Ctx, info)
	if err != nil {
		return nil, 0, fmt.Errorf("node %s: failed to get replication connection: %w", n.name, err)
	}
	if err := pglogrepl.StartReplication(t.Ctx, conn, pgx.Identifier{n.slot}.Sanitize(), 0, startOptions(n.publication)); err != nil {
		closeConn(conn)
		if isSlotBusyErr(err) {
			return nil, 0, nil
		}
		return nil, 0, fmt.Errorf("node %s: failed to hold slot %s: %w", n.name, n.slot, err)
	}
	point, err := slotPosition(t.Ctx, n.pool, n.slot)
	if err != nil {
		endAndClose(pgReplConn{conn: conn}, 0, nil)
		return nil, 0, fmt.Errorf("node %s: %w", n.name, err)
	}
	ctx, stop := context.WithCancel(context.WithoutCancel(t.Ctx))
	h := &slotHold{slot: n.slot, conn: conn, point: point, stop: stop, done: make(chan struct{})}
	go h.keep(ctx)
	logger.Info("node %s: build holds slot %s at %s", n.name, n.slot, point)
	return h, 0, nil
}

// keep answers the server until ctx ends: it sends a status update with
// the held position every statusInterval and when the server asks for one,
// and drops the changes. It ends when the connection fails, and then sets
// failed.
func (h *slotHold) keep(ctx context.Context) {
	defer close(h.done)
	next := time.Now()
	for ctx.Err() == nil {
		if !time.Now().Before(next) {
			if err := (pgReplConn{conn: h.conn}).SendStatus(ctx, h.point); err != nil {
				logger.Warn("failed to send a status update on slot %s: %v", h.slot, err)
				h.failed = true
				return
			}
			next = time.Now().Add(statusInterval)
		}
		asked, err := h.receive(ctx, next)
		if err != nil {
			if ctx.Err() == nil {
				logger.Warn("the stream that holds slot %s failed: %v", h.slot, err)
				h.failed = true
			}
			return
		}
		if asked {
			next = time.Now()
		}
	}
}

// receive waits up to deadline for one message of the server. It reports
// whether the server asks for a status update.
func (h *slotHold) receive(ctx context.Context, deadline time.Time) (bool, error) {
	rctx, cancel := context.WithDeadline(ctx, deadline)
	msg, err := h.conn.ReceiveMessage(rctx)
	cancel()
	if err != nil {
		if pgconn.Timeout(err) && ctx.Err() == nil {
			return false, nil
		}
		return false, err
	}
	switch msg := msg.(type) {
	case *pgproto3.ErrorResponse:
		return false, errors.New(msg.Message)
	case *pgproto3.CopyData:
		return askedForStatus(msg.Data), nil
	}
	return false, nil
}

// askedForStatus reports whether data is a keepalive message that asks for
// a status update.
func askedForStatus(data []byte) bool {
	if len(data) == 0 || data[0] != pglogrepl.PrimaryKeepaliveMessageByteID {
		return false
	}
	k, err := pglogrepl.ParsePrimaryKeepaliveMessage(data[1:])
	return err == nil && k.ReplyRequested
}

// release ends the hold. If the stream works, release ends it by the
// protocol with a last status update at the held position, and the slot is
// free when release returns. A failed stream is closed as it is.
func (h *slotHold) release() {
	h.stop()
	<-h.done
	c := pgReplConn{conn: h.conn}
	if h.failed {
		closeBroken(c)
		return
	}
	endAndClose(c, h.point, nil)
}

// releaseSlots releases every slot of holds.
func releaseSlots(holds map[string]*slotHold) {
	for name, h := range holds {
		h.release()
		delete(holds, name)
	}
}

// checkHold returns an error if build no longer holds the slot of node n
// with h, or if the table is no longer in the publication of blockmap. A
// stream that does not know the new block list may have read the slot
// otherwise, and without the table in the publication the changes of the
// table are not in the slot, so nothing would mark its blocks.
func (t *Task) checkHold(tx pgx.Tx, n *nodeState, info *tableInfo, h *slotHold) error {
	held, err := t.holdsSlot(tx, n, h)
	if err != nil {
		return err
	}
	if !held {
		return fmt.Errorf("build lost slot %s before it stored the block list; run blockmap build again", n.slot)
	}
	var inPub bool
	if err := tx.QueryRow(t.Ctx, inPublicationSQL, n.publication, info.schema, info.table).Scan(&inPub); err != nil {
		return err
	}
	if !inPub {
		return fmt.Errorf("%s.%s left publication %s during the build, as blockmap teardown-table does; "+
			"its changes in the meantime are not in the slot; run blockmap build again", info.schema, info.table, n.publication)
	}
	return nil
}

// holdsSlot reports whether build still holds the slot of node n with h.
func (t *Task) holdsSlot(db queries.DBQuerier, n *nodeState, h *slotHold) (bool, error) {
	pid, err := queries.GetActiveSlotPID(t.Ctx, db, n.slot)
	if err != nil {
		return false, err
	}
	return pid != nil && uint32(*pid) == h.conn.PID(), nil
}
