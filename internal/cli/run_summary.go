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
	"fmt"
	"runtime/debug"
	"strings"
	"time"

	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/logger"
	"github.com/urfave/cli/v3"
)

// commandName returns the name of cmd without the name of the program, such
// as "mtree table-diff".
func commandName(cmd *cli.Command) string {
	path := cmd.Path()
	if len(path) > 1 {
		path = path[1:]
	}
	return strings.Join(path, " ")
}

// tableResultBase returns base, the base name of the result of a diff of the
// table qualified. If base is "", it returns the base name of the result of
// a diff of this table that starts at start.
func tableResultBase(base, qualified string, start time.Time) string {
	if base != "" {
		return base
	}
	schema, table, ok := strings.Cut(qualified, ".")
	if !ok {
		schema, table = "", qualified
	}
	return utils.DiffResultBase(schema, table, start)
}

// tableCompared reports whether a diff of one table that ended with err
// compared the table: it ended without an error, or with a result that is
// not complete.
func tableCompared(err error) bool {
	return err == nil || utils.ExitCodeOf(err) == utils.ExitIncomplete
}

// recovered returns err, or, when the command panicked with r, an error
// with r and the stack of the panic. Such a run then ends as any other run
// with an error: with exit code 1 and a summary with the status error. The
// Go runtime would end it with exit code 2, the code of differences.
func recovered(r any, err error) error {
	if r == nil {
		return err
	}
	return fmt.Errorf("panic: %v\n%s", r, debug.Stack())
}

// runSummary is the summary of one diff run, with what the run gives to it
// when it ends.
type runSummary struct {
	*utils.RunSummary
	start time.Time
	// facts adds to the summary the facts of a run that ended with err, for
	// a command that does not record them while it runs. It may be nil.
	facts func(s *utils.RunSummary, err error)
	// base returns the base name of the summary file of a run that started
	// at start. It may be nil or return "": the name then comes from the
	// command, the target and the start time.
	base func(start time.Time) string
}

// startRun starts the summary of a run of the command named command on
// target. The command must defer the finish of the returned run with a
// pointer to its error.
func startRun(command, target string, facts func(*utils.RunSummary, error),
	base func(time.Time) string) *runSummary {
	return &runSummary{
		RunSummary: utils.NewRunSummary(command, target),
		start:      time.Now(),
		facts:      facts,
		base:       base,
	}
}

// finish ends the run whose error is *err. It turns a panic of the command
// into an error, adds the facts, settles the status and the exit code,
// writes the summary file and sets *err to the error that the command ends
// with. A summary that cannot be written does not change the result of the
// run. Only a deferred call of finish can see a panic.
func (r *runSummary) finish(err *error) {
	e := recovered(recover(), *err)
	if r.facts != nil {
		r.facts(r.RunSummary, e)
	}
	base := ""
	if r.base != nil {
		base = r.base(r.start)
	}
	if base == "" {
		base = utils.SummaryBase(r.Command, r.Target, r.start)
	}
	r.Settle(e)
	if path, werr := r.Write(base); werr != nil {
		logger.Warn("%v", werr)
	} else {
		logger.Info("Run summary written to %s", path)
	}
	*err = r.Result()
}

// tableTask is a diff of one table, as the summary of its run sees it.
type tableTask interface {
	// AddToSummary records the table in s as a compared table.
	AddToSummary(s *utils.RunSummary)
	// ResultDir returns the result directory that the last run published,
	// or "" if it published none.
	ResultDir() string
}

// tableFacts returns a function that adds to the summary the facts of a
// diff of one table. The table is the only object of the run. It gives its
// facts when the diff compared it or published its result: a published
// result holds the verdict on the table, even when an error, such as a stop
// signal, ends the run after that. Otherwise the table is an object that
// could not be compared. A run that stopped before it knew its table has no
// object.
func tableFacts(task tableTask) func(*utils.RunSummary, error) {
	return func(s *utils.RunSummary, err error) {
		switch {
		case tableCompared(err) || task.ResultDir() != "":
			task.AddToSummary(s)
		case s.Target != "":
			s.Counts.Failed++
		}
	}
}
