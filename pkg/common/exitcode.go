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

package common

import "errors"

// ExitDifferences is the exit code of a diff that compared every object and
// found differences.
const ExitDifferences = 2

// ExitIncomplete is the exit code of a diff that ended, but did not compare
// some objects, or compared them without some of the data it needs, for
// example a Merkle tree diff that did not read the changes of CDC on a node.
// Its verdict covers only the other objects.
const ExitIncomplete = 3

// ExitCodeOf returns the exit code of a command that ends with err: 0 for
// nil, the code that err carries, or 1.
func ExitCodeOf(err error) int {
	if err == nil {
		return 0
	}
	var withCode interface{ ExitCode() int }
	if errors.As(err, &withCode) {
		return withCode.ExitCode()
	}
	return 1
}

// IncompleteError is the error of a diff that ended, but could not compare
// some objects. The facts of the run decide the exit code of the command.
// It is not an ExitCodeError, so that the task store records such a run as
// failed.
type IncompleteError struct {
	Err error
}

// Error returns the message of the wrapped error.
func (e *IncompleteError) Error() string { return e.Err.Error() }

// Unwrap returns the wrapped error.
func (e *IncompleteError) Unwrap() error { return e.Err }

// ExitCode returns ExitIncomplete.
func (e *IncompleteError) ExitCode() int { return ExitIncomplete }

// ExitCodeError wraps an error with a specific process exit code, letting a
// caller distinguish how severe a failure was without parsing stdout.
//
// This lives in pkg/common because the value is most naturally constructed
// where the divergence is found (inside internal/consistency/diff), and
// internal/cli already depends on that package.
type ExitCodeError struct {
	Code int
	Err  error
}

// Error returns the wrapped error's message, so that carrying an exit code
// changes nothing about how the failure reads. A value built without a
// wrapped error still has to say something, since a caller is free to print
// it before it looks at the code.
func (e *ExitCodeError) Error() string {
	if e.Err == nil {
		return "exit code error"
	}
	return e.Err.Error()
}

// Unwrap returns the wrapped error, so errors.Is and errors.As see past the
// exit code to the failure underneath it.
func (e *ExitCodeError) Unwrap() error { return e.Err }

// ExitCode is the method main.go looks for (via errors.As) to pick a
// process exit code other than the generic 1 a plain error gets.
func (e *ExitCodeError) ExitCode() int { return e.Code }
