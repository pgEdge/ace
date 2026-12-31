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
	"slices"
	"strings"
	"testing"

	"github.com/charmbracelet/log"
	"github.com/pgedge/ace/pkg/logger"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"
)

// eachCommand calls f for every command of ace that does work. name is the
// name of the command with the names of its groups. args is a command line of
// ace that runs the command, with its required flags and without arguments.
func eachCommand(f func(cmd *cli.Command, name string, args []string)) {
	var walk func(cmd *cli.Command, path []string)
	walk = func(cmd *cli.Command, path []string) {
		for _, sub := range cmd.Commands {
			walk(sub, append(slices.Clone(path), sub.Name))
		}
		if len(cmd.Commands) > 0 {
			return
		}
		args := append([]string{"ace"}, path...)
		for _, flag := range cmd.Flags {
			if r, ok := flag.(cli.RequiredFlag); ok && r.IsRequired() {
				args = append(args, "--"+flag.Names()[0]+"=x")
			}
		}
		f(cmd, strings.Join(path, " "), args)
	}
	walk(SetupCLI("test"), nil)
}

// A command with too many arguments, or without the argument that it needs,
// is an error that names the command and says how to use it.
func TestCommandArguments(t *testing.T) {
	seen := 0
	eachCommand(func(cmd *cli.Command, name string, args []string) {
		if !strings.HasPrefix(cmd.ArgsUsage, clusterArgs) {
			return
		}
		seen++
		t.Run(name, func(t *testing.T) {
			run := func(more ...string) error {
				return SetupCLI("test").Run(context.Background(), append(slices.Clone(args), more...))
			}
			require.EqualError(t, run("a", "b", "c"),
				"unexpected arguments for "+name+" (usage: "+cmd.ArgsUsage+")")

			_, target, _ := strings.Cut(cmd.ArgsUsage, " ")
			if strings.HasPrefix(target, "<") {
				require.EqualError(t, run(), "missing required argument for "+name+": needs "+target)
				require.ErrorContains(t, run("a"), `"a" was read as the `+target+" argument")
			} else {
				require.ErrorContains(t, run(), "cluster name is required")
			}
			if target == "" {
				require.EqualError(t, run("a", "b"),
					"unexpected arguments for "+name+" (usage: "+cmd.ArgsUsage+")")
			}
		})
	})
	require.NotZero(t, seen)
}

// The target is the argument after the cluster, if the command has one.
func TestClusterAndTarget(t *testing.T) {
	for _, tc := range []struct {
		argsUsage       string
		args            []string
		cluster, target string
	}{
		{clusterArgs, []string{"c"}, "c", ""},
		{tableArgs, []string{"c", "s.t"}, "c", "s.t"},
		{"[cluster] <repset>", []string{"c", "r"}, "c", "r"},
	} {
		t.Run(tc.argsUsage, func(t *testing.T) {
			var cluster, target string
			app := &cli.Command{Name: "ace", Commands: []*cli.Command{
				subcommand("cmd", "", tc.argsUsage, nil, func(cmd *cli.Command) (err error) {
					cluster, target, err = clusterAndTarget(cmd)
					return err
				}),
			}}
			require.NoError(t, app.Run(context.Background(), append([]string{"ace", "cmd"}, tc.args...)))
			require.Equal(t, tc.cluster, cluster)
			require.Equal(t, tc.target, target)
		})
	}
}

// Every command reads --quiet and --debug in the same way, if it has them.
func TestLogLevelFlags(t *testing.T) {
	old := logger.Log.GetLevel()
	t.Cleanup(func() { logger.SetLevel(old) })

	eachCommand(func(cmd *cli.Command, name string, args []string) {
		has := func(flag string) bool {
			return slices.ContainsFunc(cmd.Flags, func(f cli.Flag) bool { return slices.Contains(f.Names(), flag) })
		}
		t.Run(name, func(t *testing.T) {
			// The action is not a part of the test, so it does nothing.
			cmd.Action = func(context.Context, *cli.Command) error { return nil }
			level := func(flags ...string) log.Level {
				line := append([]string{"ace"}, args[len(strings.Fields(name))+1:]...)
				app := &cli.Command{Name: "ace", Flags: cmd.Flags, Before: cmd.Before, Action: cmd.Action}
				require.NoError(t, app.Run(context.Background(), append(line, flags...)))
				return logger.Log.GetLevel()
			}
			require.Equal(t, log.InfoLevel, level())
			if has("debug") {
				require.Equal(t, log.DebugLevel, level("--debug"))
			}
			if has("quiet") {
				require.Equal(t, log.WarnLevel, level("--quiet"))
				require.Equal(t, log.DebugLevel, level("--quiet", "--debug"))
			}
		})
	})
}
