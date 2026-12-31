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
	"strings"

	"github.com/charmbracelet/log"
	"github.com/pgedge/ace/pkg/logger"
	"github.com/urfave/cli/v3"
)

// Forms of the arguments of a command.
const (
	clusterArgs = "[cluster]"
	tableArgs   = "[cluster] <table>"
)

// subcommand returns a command that sets the log level from its flags and then
// runs action. argsUsage is the form of its arguments, and it is empty for a
// command without arguments. action checks the arguments.
func subcommand(name, usage, argsUsage string, flags []cli.Flag, action func(*cli.Command) error) *cli.Command {
	return &cli.Command{
		Name:      name,
		Usage:     usage,
		ArgsUsage: argsUsage,
		Flags:     flags,
		Before:    setLogLevel,
		Action: func(_ context.Context, cmd *cli.Command) error {
			return action(cmd)
		},
	}
}

// setLogLevel sets the log level from the flags --debug and --quiet of cmd.
// With both of them the level is debug. A command can have only one of the
// flags or none.
func setLogLevel(ctx context.Context, cmd *cli.Command) (context.Context, error) {
	switch {
	case cmd.Bool("debug"):
		logger.SetLevel(log.DebugLevel)
	case isQuiet(cmd):
		logger.SetLevel(log.WarnLevel)
	default:
		logger.SetLevel(log.InfoLevel)
	}
	return ctx, nil
}

// isQuiet reports whether cmd has --quiet. --debug cancels it.
func isQuiet(cmd *cli.Command) bool {
	return cmd.Bool("quiet") && !cmd.Bool("debug")
}

// commandName returns the name of cmd without the name of the program, such
// as "mtree table-diff".
func commandName(cmd *cli.Command) string {
	path := cmd.Path()
	if len(path) > 1 {
		path = path[1:]
	}
	return strings.Join(path, " ")
}

// clusterAndTarget returns the cluster of cmd and what the command works on,
// for example a table. The ArgsUsage of cmd says whether the command has such
// a target: it is "[cluster]", or "[cluster]" and the target after it. Without
// one, target is empty. A cluster that is not given is the default cluster.
func clusterAndTarget(cmd *cli.Command) (cluster, target string, err error) {
	placeholder := strings.TrimSpace(strings.TrimPrefix(cmd.ArgsUsage, clusterArgs))
	required := 0
	if placeholder != "" {
		required = 1
	}
	cluster, rest, err := resolveClusterArg(commandName(cmd), placeholder, cmd.ArgsUsage, required, cmd.Args().Slice())
	if err != nil {
		return "", "", err
	}
	if required == 1 {
		target = rest[0]
	}
	return cluster, target, nil
}
