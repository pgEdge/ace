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
	"fmt"

	"github.com/charmbracelet/log"
	"github.com/pgedge/ace/internal/consistency/blockmap"
	"github.com/pgedge/ace/pkg/logger"
	"github.com/urfave/cli/v3"
)

// blockmapCommand returns the blockmap command group.
func blockmapCommand(commonFlags []cli.Flag) *cli.Command {
	teardownFlags := append([]cli.Flag{
		&cli.BoolFlag{
			Name:  "force",
			Usage: "Remove blockmap even if another process, such as blockmap listen, uses its slot; that process then stops",
		},
	}, commonFlags...)

	return &cli.Command{
		Name:    "blockmap",
		Aliases: []string{"bmap"},
		Usage:   "Block map operations: block hashes of a table kept fresh by logical decoding",
		Commands: []*cli.Command{
			{
				Name:      "init",
				Usage:     "Create the schema, the publication and the replication slot of blockmap",
				ArgsUsage: "[cluster]",
				Flags:     commonFlags,
				Before:    blockmapLogLevel,
				Action: func(_ context.Context, cmd *cli.Command) error {
					if cmd.Args().Len() > 1 {
						return fmt.Errorf("unexpected arguments for blockmap init (usage: [cluster])")
					}
					return BlockmapInitCLI(cmd)
				},
			},
			{
				Name:      "teardown",
				Usage:     "Remove the schema, the publication and the replication slot of blockmap",
				ArgsUsage: "[cluster]",
				Flags:     teardownFlags,
				Before:    blockmapLogLevel,
				Action: func(_ context.Context, cmd *cli.Command) error {
					if cmd.Args().Len() > 1 {
						return fmt.Errorf("unexpected arguments for blockmap teardown (usage: [cluster])")
					}
					return BlockmapTeardownCLI(cmd)
				},
			},
		},
	}
}

// blockmapLogLevel sets the log level from the debug and quiet flags.
func blockmapLogLevel(ctx context.Context, cmd *cli.Command) (context.Context, error) {
	switch {
	case cmd.Bool("debug"):
		logger.SetLevel(log.DebugLevel)
	case cmd.Bool("quiet"):
		logger.SetLevel(log.WarnLevel)
	default:
		logger.SetLevel(log.InfoLevel)
	}
	return ctx, nil
}

// newBlockmapTask returns a task with the common options of cmd.
func newBlockmapTask(cmd *cli.Command, name string) (*blockmap.Task, error) {
	clusterName, _, err := resolveClusterArg(name, "", "[cluster]", 0, cmd.Args().Slice())
	if err != nil {
		return nil, err
	}
	task := blockmap.NewTask()
	task.ClusterName = clusterName
	task.DBName = cmd.String("dbname")
	task.Nodes = cmd.String("nodes")
	task.QuietMode = cmd.Bool("quiet")
	return task, nil
}

func BlockmapInitCLI(cmd *cli.Command) error {
	task, err := newBlockmapTask(cmd, "blockmap init")
	if err != nil {
		return err
	}
	if err := task.Init(); err != nil {
		return fmt.Errorf("error during blockmap init: %w", err)
	}
	return nil
}

func BlockmapTeardownCLI(cmd *cli.Command) error {
	task, err := newBlockmapTask(cmd, "blockmap teardown")
	if err != nil {
		return err
	}
	task.Force = cmd.Bool("force")
	if err := task.Teardown(); err != nil {
		return fmt.Errorf("error during blockmap teardown: %w", err)
	}
	return nil
}
