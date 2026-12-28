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

package taskstore

import (
	"errors"
	"maps"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/pgedge/ace/pkg/logger"
	"github.com/pgedge/ace/pkg/types"
)

// StoreOptions say where a task writes its record.
type StoreOptions struct {
	// SkipDBUpdate turns the record of the task off.
	SkipDBUpdate bool `json:"skip_db_update"`
	// TaskStore is the open store to use. The task does not close it.
	TaskStore *Store `json:"-"`
	// TaskStorePath is the database to open when TaskStore is nil. Empty
	// means the default database.
	TaskStorePath string `json:"taskstore_path"`
}

// errNoResult is the error of a run that ended with a panic.
var errNoResult = errors.New("the task stopped before it returned a result")

// RunTask calls run and keeps the status of task and its record in the store
// up to date. command is the name of the command in the log.
//
// start is the record at the start of the run. The caller sets the schema,
// the table, the replication set, the diff file and the context, and RunTask
// sets the other fields. When run ends, the diff file and the context that
// it returns replace those of start.
//
// The status is COMPLETED if run returns no error. Otherwise it is FAILED,
// and the context gets the text of the error as "error". run can return a
// record with its own Status when its error is a result and not a failure.
//
// While run works, opts.TaskStore is the open store, so that the tasks that
// run starts can use it too. A problem with the store is only a warning: it
// does not stop the task.
func RunTask(command string, task *types.Task, opts *StoreOptions, start Record, run func() (Record, error)) error {
	if strings.TrimSpace(task.TaskID) == "" {
		task.TaskID = uuid.NewString()
	}
	task.StartedAt = time.Now()
	task.TaskStatus = StatusRunning

	recorder := openRecorder(command, opts)
	if recorder != nil {
		defer closeRecorder(command, opts, recorder)

		start.TaskID = task.TaskID
		start.TaskType = task.TaskType
		start.Status = task.TaskStatus
		start.ClusterName = task.ClusterName
		start.StartedAt = task.StartedAt
		if err := recorder.Create(start); err != nil {
			logger.Warn("%s: unable to write initial task status (%v)", command, err)
		}
	}

	// A run that panics returns no record: the diff file and the context of
	// the start stay then.
	end := Record{DiffFilePath: start.DiffFilePath, TaskContext: start.TaskContext}
	err := errNoResult
	defer func() {
		task.FinishedAt = time.Now()
		task.TimeTaken = task.FinishedAt.Sub(task.StartedAt).Seconds()
		task.TaskStatus = endStatus(end, err)

		if !recorder.Created() {
			return
		}
		end.TaskID = task.TaskID
		end.Status = task.TaskStatus
		end.FinishedAt = task.FinishedAt
		end.TimeTaken = task.TimeTaken
		if end.Status == StatusFailed && err != nil {
			end.TaskContext = maps.Clone(end.TaskContext)
			if end.TaskContext == nil {
				end.TaskContext = make(map[string]any)
			}
			end.TaskContext["error"] = err.Error()
		}
		if updateErr := recorder.Update(end); updateErr != nil {
			logger.Warn("%s: unable to update task status (%v)", command, updateErr)
		}
	}()

	end, err = run()
	return err
}

// endStatus returns the status of a task that ended with the record end and
// the error err.
func endStatus(end Record, err error) string {
	switch {
	case end.Status != "":
		return end.Status
	case err != nil:
		return StatusFailed
	default:
		return StatusCompleted
	}
}

// openRecorder returns the recorder of a task, or nil if the task has no
// record. A store that it opens becomes opts.TaskStore.
func openRecorder(command string, opts *StoreOptions) *Recorder {
	if opts.SkipDBUpdate {
		return nil
	}
	recorder, err := NewRecorder(opts.TaskStore, opts.TaskStorePath)
	if err != nil {
		logger.Warn("%s: unable to initialise task store (%v)", command, err)
		return nil
	}
	opts.TaskStore = recorder.Store()
	return recorder
}

// closeRecorder closes the store if the recorder opened it, and removes it
// from opts. A store that the caller of the task gave stays open.
func closeRecorder(command string, opts *StoreOptions, recorder *Recorder) {
	if !recorder.OwnsStore() {
		return
	}
	opts.TaskStore = nil
	if err := recorder.Close(); err != nil {
		logger.Warn("%s: failed to close task store (%v)", command, err)
	}
}
