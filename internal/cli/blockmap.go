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
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/charmbracelet/log"
	"github.com/pgedge/ace/internal/consistency/blockmap"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/logger"
	"github.com/urfave/cli/v3"
)

// blockmapCommand returns the blockmap command group. init, teardown, build
// and teardown-table change every node of the cluster, so they take no
// --nodes.
func blockmapCommand(commonFlags []cli.Flag) *cli.Command {
	allNodesFlags := withoutNodesFlag(commonFlags)
	return &cli.Command{
		Name:    "blockmap",
		Aliases: []string{"bmap"},
		Usage:   "Block map operations: block hashes of a table kept fresh by logical decoding",
		Commands: []*cli.Command{
			blockmapSubcommand("init", "Create the schema, the publication and the replication slot of blockmap on every node",
				"[cluster]", allNodesFlags, BlockmapInitCLI),
			blockmapSubcommand("teardown", "Remove the schema, the publication and the replication slot of blockmap from every node",
				"[cluster]", blockmapTeardownFlags(allNodesFlags), BlockmapTeardownCLI),
			blockmapSubcommand("build", "Cut a table into blocks and store the block hashes on every node",
				"[cluster] <table>", blockmapBuildFlags(allNodesFlags), BlockmapBuildCLI),
			blockmapSubcommand("listen", "Keep the block lists fresh from the replication slot until stopped",
				"[cluster]", blockmapListenFlags(commonFlags), BlockmapListenCLI),
			blockmapSubcommand("update", "Read the replication slot up to now and make all block lists fresh",
				"[cluster]", commonFlags, BlockmapUpdateCLI),
			blockmapSubcommand("teardown-table", "Remove the block list of a table from every node",
				"[cluster] <table>", allNodesFlags, BlockmapTeardownTableCLI),
			blockmapSubcommand("check", "Check the structure of the block lists of a table, or of all tables, on the nodes",
				"[cluster] [table]", commonFlags, BlockmapCheckCLI),
		},
	}
}

// withoutNodesFlag returns flags without the --nodes flag.
func withoutNodesFlag(flags []cli.Flag) []cli.Flag {
	var out []cli.Flag
	for _, f := range flags {
		if !slices.Contains(f.Names(), "nodes") {
			out = append(out, f)
		}
	}
	return out
}

// blockmapSubcommand returns one command of the blockmap group.
func blockmapSubcommand(name, usage, argsUsage string, flags []cli.Flag, action func(*cli.Command) error) *cli.Command {
	return &cli.Command{
		Name:      name,
		Usage:     usage,
		ArgsUsage: argsUsage,
		Flags:     flags,
		Before:    blockmapLogLevel,
		Action: func(_ context.Context, cmd *cli.Command) error {
			return action(cmd)
		},
	}
}

// blockmapTeardownFlags returns the flags of blockmap teardown.
func blockmapTeardownFlags(commonFlags []cli.Flag) []cli.Flag {
	return append([]cli.Flag{
		&cli.BoolFlag{
			Name:  "force",
			Usage: "Remove blockmap even if another process, such as blockmap listen, uses its slot; that process then stops",
		},
	}, commonFlags...)
}

// blockmapBuildFlags returns the flags of blockmap build.
func blockmapBuildFlags(commonFlags []cli.Flag) []cli.Flag {
	return append([]cli.Flag{
		&cli.IntFlag{Name: "block-size", Usage: "Rows per block", Value: config.DefaultBlockSize},
		&cli.IntFlag{Name: "workers", Usage: "Hashing workers per node", Value: 4},
		&cli.DurationFlag{Name: "slot-wait", Usage: "Longest wait for the replication slot of blockmap, counted from the first failed try; 0 means no limit", Value: 10 * time.Minute},
	}, commonFlags...)
}

// blockmapListenFlags returns the flags of blockmap listen.
func blockmapListenFlags(commonFlags []cli.Flag) []cli.Flag {
	return append([]cli.Flag{
		&cli.DurationFlag{Name: "rehash-interval", Usage: "How often listen hashes dirty blocks again", Value: 10 * time.Second},
		&cli.IntFlag{Name: "rehash-batch", Usage: "Largest number of dirty blocks that listen hashes again on a node each rehash interval", Value: 1000},
		&cli.DurationFlag{Name: "slot-wait", Usage: "Longest wait for the replication slot of blockmap, counted from the first failed try; 0 means no limit", Value: 10 * time.Minute},
	}, commonFlags...)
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

// setBlockmapFlags writes the common options of cmd to task. A command that
// always works on every node has no --nodes.
func setBlockmapFlags(task *blockmap.Task, cmd *cli.Command) {
	task.DBName = cmd.String("dbname")
	if cmd.IsSet("nodes") {
		task.Nodes = cmd.String("nodes")
	}
	task.QuietMode = cmd.Bool("quiet")
}

// newBlockmapTask returns a task with the common options of cmd.
func newBlockmapTask(cmd *cli.Command, name string) (*blockmap.Task, error) {
	clusterName, _, err := resolveClusterArg(name, "", "[cluster]", 0, cmd.Args().Slice())
	if err != nil {
		return nil, err
	}
	task := blockmap.NewTask()
	task.ClusterName = clusterName
	setBlockmapFlags(task, cmd)
	return task, nil
}

func BlockmapInitCLI(cmd *cli.Command) error {
	if cmd.Args().Len() > 1 {
		return fmt.Errorf("unexpected arguments for blockmap init (usage: [cluster])")
	}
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
	if cmd.Args().Len() > 1 {
		return fmt.Errorf("unexpected arguments for blockmap teardown (usage: [cluster])")
	}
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

func BlockmapBuildCLI(cmd *cli.Command) error {
	task, err := newBlockmapTableTask(cmd, "blockmap build")
	if err != nil {
		return err
	}
	task.BlockSize = cmd.Int("block-size")
	task.Workers = cmd.Int("workers")
	task.SlotWait = cmd.Duration("slot-wait")
	if err := task.Build(); err != nil {
		return fmt.Errorf("error during blockmap build: %w", err)
	}
	return nil
}

func BlockmapListenCLI(cmd *cli.Command) error {
	task, err := newBlockmapTask(cmd, "blockmap listen")
	if err != nil {
		return err
	}
	task.RehashInterval = cmd.Duration("rehash-interval")
	task.RehashBatch = cmd.Int("rehash-batch")
	task.SlotWait = cmd.Duration("slot-wait")
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	task.Ctx = ctx
	logger.Info("blockmap listen started. Press Ctrl+C to stop.")
	if err := task.Listen(ctx); err != nil {
		return fmt.Errorf("blockmap listen stopped: %w", err)
	}
	return nil
}

func BlockmapUpdateCLI(cmd *cli.Command) error {
	task, err := newBlockmapTask(cmd, "blockmap update")
	if err != nil {
		return err
	}
	if err := task.Update(); err != nil {
		return fmt.Errorf("error during blockmap update: %w", err)
	}
	return nil
}

func BlockmapTeardownTableCLI(cmd *cli.Command) error {
	task, err := newBlockmapTableTask(cmd, "blockmap teardown-table")
	if err != nil {
		return err
	}
	if err := task.TeardownTable(); err != nil {
		return fmt.Errorf("error during blockmap teardown-table: %w", err)
	}
	return nil
}

// BlockmapCheckCLI checks the block lists of one table, or of every table with
// a block list if the arguments name no table.
func BlockmapCheckCLI(cmd *cli.Command) error {
	clusterName, table, err := blockmapCheckArgs(cmd.Args().Slice())
	if err != nil {
		return err
	}
	task := blockmap.NewTask()
	task.ClusterName = clusterName
	task.QualifiedTableName = table
	setBlockmapFlags(task, cmd)
	if err := task.Check(); err != nil {
		return fmt.Errorf("error during blockmap check: %w", err)
	}
	return nil
}

// blockmapCheckArgs returns the cluster and the table of the arguments of
// blockmap check. The table is optional. A table name has the form
// schema.table, so a single argument with a dot is the table of the default
// cluster, also when a cluster has the same name. A single argument without
// a dot is the cluster.
func blockmapCheckArgs(args []string) (string, string, error) {
	required := 0
	if len(args) == 2 || (len(args) == 1 && strings.Contains(args[0], ".")) {
		required = 1
	}
	clusterName, positional, err := resolveClusterArg("blockmap check", "<table>", "[cluster] [table]", required, args)
	if err != nil {
		return "", "", err
	}
	if required == 0 {
		return clusterName, "", nil
	}
	return clusterName, positional[0], nil
}

// newBlockmapTableTask returns a task on the table of cmd with the common
// options of cmd.
func newBlockmapTableTask(cmd *cli.Command, name string) (*blockmap.Task, error) {
	clusterName, positional, err := resolveClusterArg(name, "<table>", "[cluster] <table>", 1, cmd.Args().Slice())
	if err != nil {
		return nil, err
	}
	task := blockmap.NewTask()
	task.ClusterName = clusterName
	task.QualifiedTableName = positional[0]
	setBlockmapFlags(task, cmd)
	return task, nil
}

// addBlockmapTableDiff adds "blockmap table-diff" to the blockmap group of
// app. It is the same command as table-diff: both use the block lists when
// the table has them.
func addBlockmapTableDiff(app *cli.Command) {
	var group, td *cli.Command
	for _, c := range app.Commands {
		switch c.Name {
		case "blockmap":
			group = c
		case "table-diff":
			td = c
		}
	}
	if group == nil || td == nil {
		return
	}
	group.Commands = append(group.Commands, &cli.Command{
		Name:        "table-diff",
		Usage:       td.Usage + "; with a block list, only the blocks that changed",
		ArgsUsage:   td.ArgsUsage,
		Description: td.Description,
		Flags:       td.Flags,
		Before:      td.Before,
		Action:      td.Action,
	})
}
