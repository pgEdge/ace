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

package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/logger"
	"github.com/pgedge/ace/pkg/taskstore"
	"github.com/pgedge/ace/pkg/types"
)

// target says where a task runs. Every request that starts a task has it.
type target struct {
	Cluster string   `json:"cluster"`
	Nodes   []string `json:"nodes"`
}

func (t *target) requestTarget() *target { return t }

// taskEnv is what the server knows about a task before the task exists.
type taskEnv struct {
	// ctx is the context of the request. It ends with the answer, so a task
	// uses it only for the checks before it starts.
	ctx     context.Context
	cluster string
	// nodes is a list of node names with commas between them, or all.
	nodes string
	// role is the database role of the client.
	role  string
	store taskstore.StoreOptions
}

// apiTask is a task that passed its checks and can start.
type apiTask struct {
	id  string
	run func(ctx context.Context) error
	// release, when it is set, gives back what the checks took. It is called
	// only when the task cannot start: a task that runs does it itself.
	release func()
}

// errHold means that ACE could not take the tables of an mtree task for a
// reason other than a busy table or a wrong option, for example because it
// cannot reach a node.
var errHold = errors.New("unable to take the tables of the mtree task")

// taskHandler returns the handler of the requests with the body R that start
// a task. name is the name of the command for the log. prepare makes the task
// from the request and checks that it can run; its error becomes the answer.
// The handler does everything else: it checks the method and the client,
// reads the body, starts the task and answers with the ID of the task.
func taskHandler[R any, P interface {
	*R
	requestTarget() *target
}](s *APIServer, name string, prepare func(env taskEnv, req P) (*apiTask, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeError(w, http.StatusMethodNotAllowed, "only POST is supported")
			return
		}
		if s.taskStore == nil {
			writeError(w, http.StatusServiceUnavailable, "task store unavailable")
			return
		}
		client, ok := getClientInfo(r.Context())
		if !ok || strings.TrimSpace(client.role) == "" {
			writeError(w, http.StatusUnauthorized, "client identity unavailable")
			return
		}

		defer r.Body.Close()
		req := P(new(R))
		if err := json.NewDecoder(r.Body).Decode(req); err != nil {
			writeError(w, http.StatusBadRequest, "invalid JSON payload")
			return
		}
		where := req.requestTarget()
		cluster, err := resolveClusterName(where.Cluster)
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}

		task, err := prepare(taskEnv{
			ctx:     r.Context(),
			cluster: cluster,
			nodes:   resolveNodes(where.Nodes),
			role:    client.role,
			store: taskstore.StoreOptions{
				TaskStore:     s.taskStore,
				TaskStorePath: config.Get().Server.TaskStorePath,
			},
		}, req)
		if err != nil {
			writePrepareError(w, name, err)
			return
		}
		if err := s.enqueueTask(task.id, task.run); err != nil {
			if task.release != nil {
				task.release()
			}
			logger.Error("failed to enqueue %s task: %v", name, err)
			writeError(w, http.StatusInternalServerError, "unable to enqueue task")
			return
		}
		writeJSON(w, http.StatusAccepted, taskSubmissionResponse{TaskID: task.id, Status: "QUEUED"})
	}
}

// command is a task that checks its options and nodes before it runs.
type command interface {
	Validate() error
	RunChecks(skipValidation bool) error
}

// check checks the options of cmd and then the nodes that it works with.
func check(cmd command) error {
	if err := cmd.Validate(); err != nil {
		return err
	}
	return cmd.RunChecks(true)
}

// required returns the value of the field name without spaces around it, or
// an error if it is empty.
func required(name, value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", fmt.Errorf("%s is required", name)
	}
	return value, nil
}

// resolveClusterName returns name, or the default cluster if name is empty.
func resolveClusterName(name string) (string, error) {
	cluster := strings.TrimSpace(name)
	if cluster == "" {
		cluster = config.DefaultCluster()
	}
	return required("cluster", cluster)
}

// resolveNodes returns the names of nodes with commas between them, without
// empty names and repeated names, or all if there is none.
func resolveNodes(nodes []string) string {
	// A list in a string is always valid, so there is no error to report.
	list, _ := utils.ParseNodes(strings.Join(nodes, ","))
	if len(list) == 0 {
		return "all"
	}
	return strings.Join(list, ",")
}

// tableBusyResponse is the answer when another ACE process works with the
// table of a command.
type tableBusyResponse struct {
	Error   string             `json:"error"`
	Message string             `json:"message"`
	Node    string             `json:"node"`
	Table   string             `json:"table"`
	Holder  *types.TableHolder `json:"holder,omitempty"`
}

// writePrepareError writes the answer for a task that cannot start: 409
// Conflict for a table that another ACE process works with, 500 Internal
// Server Error if ACE could not take the tables for another reason, and 400
// Bad Request for wrong options and failed checks. The answer of a 500 has a
// fixed message: the error can hold details of the connection, such as the
// host and the user, so only the log has it.
func writePrepareError(w http.ResponseWriter, name string, err error) {
	var busy *utils.TableBusyError
	switch {
	case errors.As(err, &busy):
		writeJSON(w, http.StatusConflict, tableBusyResponse{
			Error:   "table_busy",
			Message: busy.Error(),
			Node:    busy.Node,
			Table:   busy.Table,
			Holder:  busy.Holder,
		})
	case errors.Is(err, errHold):
		logger.Error("%s: %v", name, err)
		writeError(w, http.StatusInternalServerError, errHold.Error())
	default:
		logger.Warn("%s request refused: %v", name, err)
		writeError(w, http.StatusBadRequest, err.Error())
	}
}
