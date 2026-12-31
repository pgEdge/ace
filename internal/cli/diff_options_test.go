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
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/pgedge/ace/internal/consistency/diff"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"
)

// setOption sets the field f to a value that is not its default, and returns
// the text of that value.
func setOption(t *testing.T, f reflect.Value) string {
	t.Helper()
	switch f.Kind() {
	case reflect.Int, reflect.Int64:
		f.SetInt(7)
	case reflect.Float64:
		f.SetFloat(7)
	case reflect.String:
		f.SetString("7")
	case reflect.Bool:
		f.SetBool(true)
		return "true"
	case reflect.Pointer:
		seven := 7
		f.Set(reflect.ValueOf(&seven))
	default:
		t.Fatalf("the test cannot set a field of type %s", f.Type())
	}
	return "7"
}

// readFlags runs the command name of ace with args and calls read in place of
// its action. No flag is required, so that a test can give any of them alone.
func readFlags(t *testing.T, name string, args []string, read func(*cli.Command)) {
	t.Helper()
	root := SetupCLI("test")
	for _, cmd := range root.Commands {
		if cmd.Name == name {
			cmd.Before = nil
			for _, flag := range cmd.Flags {
				if f, ok := flag.(*cli.StringFlag); ok {
					f.Required = false
				}
			}
			cmd.Action = func(_ context.Context, cmd *cli.Command) error {
				read(cmd)
				return nil
			}
		}
	}
	require.NoError(t, root.Run(context.Background(), append([]string{"ace", name}, args...)))
}

// checkFlags checks that the command name has a flag for every field of the
// options that read returns. It gives one flag at a time, so a flag that sets
// the field of another flag is an error. The name of a flag is the name of the
// option in a job, with dashes.
func checkFlags[T any](t *testing.T, name string, read func(*cli.Command) T) {
	t.Helper()
	var defaults T
	readFlags(t, name, nil, func(cmd *cli.Command) { defaults = read(cmd) })
	for i := range reflect.TypeFor[T]().NumField() {
		want := defaults
		v := reflect.ValueOf(&want).Elem()
		flag := "--" + strings.ReplaceAll(v.Type().Field(i).Tag.Get("json"), "_", "-")
		value := setOption(t, v.Field(i))
		readFlags(t, name, []string{flag + "=" + value}, func(cmd *cli.Command) {
			require.Equal(t, want, read(cmd), "%s %s", name, flag)
		})
	}
}

// The command line has a flag for every option of the diff commands.
func TestFlagsForAllDiffOptions(t *testing.T) {
	common := func(cmd *cli.Command) diff.DiffOptions {
		opts, err := diffOptions(cmd)
		require.NoError(t, err)
		return opts
	}
	checkFlags(t, "table-diff", common)
	checkFlags(t, "table-diff", tableDiffOptions)
	checkFlags(t, "schema-diff", common)
	checkFlags(t, "schema-diff", tableSetOptions)
	checkFlags(t, "schema-diff", schemaDiffOptions)
	checkFlags(t, "repset-diff", common)
	checkFlags(t, "repset-diff", tableSetOptions)
}

// With --debug, --quiet has no effect on the options and on the progress bars
// either.
func TestDebugCancelsQuiet(t *testing.T) {
	for _, name := range []string{"table-diff", "schema-diff", "repset-diff"} {
		readFlags(t, name, []string{"--quiet", "--debug"}, func(cmd *cli.Command) {
			opts, err := diffOptions(cmd)
			require.NoError(t, err)
			require.False(t, opts.QuietMode, name)
			require.Equal(t, os.Stderr, utils.ProgressOutput(opts.QuietMode), name)
		})
	}
	readFlags(t, "table-rerun", []string{"--quiet", "--debug"}, func(cmd *cli.Command) {
		require.False(t, rerunOptions(cmd).QuietMode)
	})
	readFlags(t, "table-repair", []string{"--quiet", "--debug"}, func(cmd *cli.Command) {
		require.False(t, repairOptions(cmd).QuietMode)
	})
}

// The command line has a flag for every option of table-rerun.
func TestFlagsForAllRerunOptions(t *testing.T) {
	checkFlags(t, "table-rerun", rerunOptions)
}

// The command line has a flag for every option of table-repair.
func TestFlagsForAllRepairOptions(t *testing.T) {
	checkFlags(t, "table-repair", repairOptions)
}

// A time limit that is not given comes from ace.yaml, and 0 means no limit.
func TestTimeoutFlags(t *testing.T) {
	readFlags(t, "table-diff", []string{"--run-timeout=0"}, func(cmd *cli.Command) {
		opts, err := diffOptions(cmd)
		require.NoError(t, err)
		require.Nil(t, opts.BlockTimeout)
		require.NotNil(t, opts.RunTimeout)
		require.Zero(t, *opts.RunTimeout)
	})
}

// table-rerun refuses a wrong option before it writes the record of the task.
func TestRerunRefusesWrongOptions(t *testing.T) {
	for flag, want := range map[string]string{
		"--run-timeout=-1": "run_timeout must be >= 0",
		"--output=bogus":   `invalid output "bogus"`,
	} {
		t.Run(flag, func(t *testing.T) {
			t.Chdir(t.TempDir())
			store := filepath.Join(t.TempDir(), "tasks.db")
			t.Setenv("ACE_TASKS_DB", store)
			root := SetupCLI("test")
			err := root.Run(context.Background(), []string{"ace", "table-rerun", "--diff-file=d", flag, "c"})
			require.ErrorContains(t, err, want)
			require.NoFileExists(t, store)
		})
	}
}

// The diff commands use the list of nodes of the command line: a list with one
// node is an error before the cluster configuration is read.
func TestNodesFlag(t *testing.T) {
	for name, target := range map[string]string{
		"table-diff": "s.t", "schema-diff": "s", "repset-diff": "r",
	} {
		t.Run(name, func(t *testing.T) {
			t.Chdir(t.TempDir())
			root := SetupCLI("test")
			err := root.Run(context.Background(), []string{"ace", name, "--nodes=n1", "no-such-cluster", target})
			require.ErrorContains(t, err, "needs at least two nodes to compare")
		})
	}
}
