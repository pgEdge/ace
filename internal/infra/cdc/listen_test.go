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

package cdc

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestIsSlotBusyErr(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "direct 55006 PgError",
			err:  &pgconn.PgError{Code: "55006", Message: "replication slot is active"},
			want: true,
		},
		{
			name: "wrapped 55006 PgError",
			err:  fmt.Errorf("StartReplication failed: %w", &pgconn.PgError{Code: "55006"}),
			want: true,
		},
		{
			name: "different SQLSTATE",
			err:  &pgconn.PgError{Code: "42704"},
			want: false,
		},
		{
			name: "plain error",
			err:  errors.New("some other failure"),
			want: false,
		},
		{
			name: "nil error",
			err:  nil,
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isSlotBusyErr(tt.err); got != tt.want {
				t.Errorf("isSlotBusyErr() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestIsRetryableApplyErr(t *testing.T) {
	for code, want := range map[string]bool{
		"40P01": true,
		"40001": true,
		"P0001": false,
		"23505": false,
		"55006": false,
	} {
		err := fmt.Errorf("failed to update mtree counters: %w", &pgconn.PgError{Code: code})
		if got := isRetryableApplyErr(err); got != want {
			t.Errorf("code %s: got %v, want %v", code, got, want)
		}
	}
	if isRetryableApplyErr(errors.New("connection lost")) {
		t.Error("an error with no SQLSTATE is not retryable")
	}
	if isRetryableApplyErr(nil) {
		t.Error("nil is not retryable")
	}
}

func TestRetryApply(t *testing.T) {
	deadlock := fmt.Errorf("failed to apply: %w", &pgconn.PgError{Code: "40P01"})
	other := fmt.Errorf("failed to apply: %w", &pgconn.PgError{Code: "23505"})

	calls := 0
	err := retryApply(context.Background(), "test", func() error {
		calls++
		if calls < maxApplyAttempts {
			return deadlock
		}
		return nil
	})
	if err != nil || calls != maxApplyAttempts {
		t.Errorf("a deadlock before the last attempt: got err %v after %d calls, want nil after %d", err, calls, maxApplyAttempts)
	}

	calls = 0
	err = retryApply(context.Background(), "test", func() error {
		calls++
		return deadlock
	})
	if !errors.Is(err, deadlock) || calls != maxApplyAttempts {
		t.Errorf("a deadlock on every attempt: got err %v after %d calls, want the deadlock after %d", err, calls, maxApplyAttempts)
	}

	calls = 0
	err = retryApply(context.Background(), "test", func() error {
		calls++
		return other
	})
	if !errors.Is(err, other) || calls != 1 {
		t.Errorf("an error that is not retryable: got err %v after %d calls, want it after 1", err, calls)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls = 0
	err = retryApply(ctx, "test", func() error {
		calls++
		return deadlock
	})
	if !errors.Is(err, deadlock) || calls != 1 {
		t.Errorf("a cancelled context: got err %v after %d calls, want the deadlock after 1", err, calls)
	}
}
