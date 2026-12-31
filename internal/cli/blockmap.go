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

	"github.com/pgedge/ace/internal/consistency/blockmap"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/logger"
	"github.com/urfave/cli/v3"
)

// blockmapCommand returns the blockmap command group. init, teardown, build
// and teardown-table change every node of the cluster, so they take no
// --nodes. table-diff is the same command as the one outside the group: both
// use the block list of the table if it has one.
func blockmapCommand(commonFlags, tableDiffFlags []cli.Flag) *cli.Command {
	allNodesFlags := withoutNodesFlag(commonFlags)
	return &cli.Command{
		Name:    "blockmap",
		Aliases: []string{"bmap"},
		Usage:   "Block map operations: block hashes of a table kept fresh by logical decoding",
		Commands: []*cli.Command{
			subcommand("init", "Create the schema, the publication and the replication slot of blockmap on every node",
				clusterArgs, allNodesFlags, BlockmapInitCLI),
			subcommand("teardown", "Remove the schema, the publication and the replication slot of blockmap from every node",
				clusterArgs, blockmapTeardownFlags(allNodesFlags), BlockmapTeardownCLI),
			subcommand("build", "Cut a table into blocks and store the block hashes on every node",
				tableArgs, blockmapBuildFlags(allNodesFlags), BlockmapBuildCLI),
			subcommand("listen", "Keep the block lists fresh from the replication slot until stopped",
				clusterArgs, blockmapListenFlags(commonFlags), BlockmapListenCLI),
			subcommand("update", "Read the replication slot up to now and make all block lists fresh",
				clusterArgs, commonFlags, BlockmapUpdateCLI),
			subcommand("teardown-table", "Remove the block list of a table from every node",
				tableArgs, allNodesFlags, BlockmapTeardownTableCLI),
			subcommand("check", "Check the structure of the block lists of a table, or of all tables, on the nodes",
				"[cluster] [table]", commonFlags, BlockmapCheckCLI),
			tableDiffCommand("Compare tables between PostgreSQL databases; with a block list, only the blocks that changed", tableDiffFlags),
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

// setBlockmapFlags writes the common options of cmd to task. A command that
// always works on every node has no --nodes.
func setBlockmapFlags(task *blockmap.Task, cmd *cli.Command) {
	task.DBName = cmd.String("dbname")
	if cmd.IsSet("nodes") {
		task.Nodes = cmd.String("nodes")
	}
	task.QuietMode = isQuiet(cmd)
}

// newBlockmapTask returns a task with the arguments and the common options of
// cmd.
func newBlockmapTask(cmd *cli.Command) (*blockmap.Task, error) {
	clusterName, table, err := clusterAndTarget(cmd)
	if err != nil {
		return nil, err
	}
	task := blockmap.NewTask()
	task.ClusterName = clusterName
	task.QualifiedTableName = table
	setBlockmapFlags(task, cmd)
	return task, nil
}

// BlockmapInitCLI prepares every node for block lists.
func BlockmapInitCLI(cmd *cli.Command) error {
	task, err := newBlockmapTask(cmd)
	if err != nil {
		return err
	}
	if err := task.Init(); err != nil {
		return fmt.Errorf("error during blockmap init: %w", err)
	}
	return nil
}

// BlockmapTeardownCLI removes everything that blockmap has on the nodes.
func BlockmapTeardownCLI(cmd *cli.Command) error {
	task, err := newBlockmapTask(cmd)
	if err != nil {
		return err
	}
	task.Force = cmd.Bool("force")
	if err := task.Teardown(); err != nil {
		return fmt.Errorf("error during blockmap teardown: %w", err)
	}
	return nil
}

// BlockmapBuildCLI builds the block list of a table on every node.
func BlockmapBuildCLI(cmd *cli.Command) error {
	task, err := newBlockmapTask(cmd)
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

// BlockmapListenCLI keeps the block lists fresh until a signal or an error stops
// it.
func BlockmapListenCLI(cmd *cli.Command) error {
	task, err := newBlockmapTask(cmd)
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

// BlockmapUpdateCLI makes all block lists fresh once.
func BlockmapUpdateCLI(cmd *cli.Command) error {
	task, err := newBlockmapTask(cmd)
	if err != nil {
		return err
	}
	if err := task.Update(); err != nil {
		return fmt.Errorf("error during blockmap update: %w", err)
	}
	return nil
}

// BlockmapTeardownTableCLI removes the block list of a table from every node.
func BlockmapTeardownTableCLI(cmd *cli.Command) error {
	task, err := newBlockmapTask(cmd)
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
