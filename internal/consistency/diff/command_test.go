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

package diff

import (
	"context"
	"errors"
	"reflect"
	"testing"

	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/taskstore"
	"github.com/stretchr/testify/require"
)

// stepCommand writes the names of its steps to steps and fails at failAt.
type stepCommand struct {
	steps  []string
	failAt string
	err    error
}

func (c *stepCommand) step(name string) error {
	c.steps = append(c.steps, name)
	if name == c.failAt {
		return c.err
	}
	return nil
}

func (c *stepCommand) Validate() error { return c.step("validate") }
func (c *stepCommand) RunChecks(skipValidation bool) error {
	if !skipValidation {
		return errors.New("the options are checked twice")
	}
	return c.step("checks")
}
func (c *stepCommand) ExecuteTask() error { return c.step("execute") }

// Run stops at the first step that fails, and its error names the step and
// keeps the error of the step, which can have an exit code.
func TestRunStopsAtFailedStep(t *testing.T) {
	cases := []struct {
		failAt, want string
		steps        []string
	}{
		{"", "", []string{"validate", "checks", "execute"}},
		{"validate", "validation failed: broken", []string{"validate"}},
		{"checks", "checks failed: broken", []string{"validate", "checks"}},
		{"execute", "execution failed: broken", []string{"validate", "checks", "execute"}},
	}
	for _, tc := range cases {
		t.Run("fail at "+tc.failAt, func(t *testing.T) {
			cmd := &stepCommand{failAt: tc.failAt, err: &utils.ExitCodeError{Code: 7, Err: errors.New("broken")}}
			err := Run(cmd)
			require.Equal(t, tc.steps, cmd.steps)
			if tc.failAt == "" {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, tc.want)
			var code *utils.ExitCodeError
			require.ErrorAs(t, err, &code)
			require.Equal(t, 7, code.Code)
		})
	}
}

// The three commands refuse a wrong value of a common option in Validate, so
// before the first connection to a node.
func TestCommandsRefuseWrongCommonOptions(t *testing.T) {
	cfg := &config.Config{}
	cfg.TableDiff.MinBlockSize = 1000
	cfg.TableDiff.MaxBlockSize = 100000
	useConfig(t, cfg)

	cases := []struct {
		name string
		set  func(*DiffCommand)
		want string
	}{
		{"cluster", func(c *DiffCommand) { c.ClusterName = "" }, "cluster name is required"},
		{"connections", func(c *DiffCommand) { c.MaxConnections = -1 }, "max_connections"},
		{"block timeout", func(c *DiffCommand) { c.BlockTimeout = intPtr(-5) }, "block_timeout"},
		{"run timeout", func(c *DiffCommand) { c.RunTimeout = intPtr(-5) }, "run_timeout"},
		{"slicer", func(c *DiffCommand) { c.Slicer = "bogus" }, "bogus"},
		{"negative block", func(c *DiffCommand) { c.BlockSize, c.OverrideBlockSize = -5, true }, "should be > 0"},
		{"small block", func(c *DiffCommand) { c.BlockSize = 10 }, "should be >= 1000"},
		{"large block", func(c *DiffCommand) { c.BlockSize = 1000000 }, "should be <= 100000"},
		{"concurrency", func(c *DiffCommand) { c.ConcurrencyFactor = 10 }, "concurrency_factor"},
		{"output", func(c *DiffCommand) { c.Output = "xml" }, "invalid output"},
	}
	for _, tc := range cases {
		td, sd, rd := NewTableDiffTask(), NewSchemaDiffTask(), NewRepsetDiffTask()
		td.QualifiedTableName, sd.SchemaName, rd.RepsetName = "s.t", "s", "r"
		for name, cmd := range map[string]struct {
			common   *DiffCommand
			validate func() error
		}{
			"table-diff":  {&td.DiffCommand, td.Validate},
			"schema-diff": {&sd.DiffCommand, sd.Validate},
			"repset-diff": {&rd.DiffCommand, rd.Validate},
		} {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				cmd.common.ClusterName = "c"
				cmd.common.Nodes = "n1,n2"
				tc.set(cmd.common)
				require.ErrorContains(t, cmd.validate(), tc.want)
			})
		}
	}
}

// A block size outside the limits is accepted when the user asks for it, and
// a configuration without an upper limit has none.
func TestBlockSizeLimits(t *testing.T) {
	cfg := &config.Config{}
	cfg.TableDiff.MinBlockSize = 1000

	c := newDiffCommand(taskstore.TaskTypeTableDiff)
	c.ClusterName = "c"
	c.BlockSize = 5000000
	require.NoError(t, c.checkOptions(cfg))
	c.BlockSize = 10
	require.Error(t, c.checkOptions(cfg))
	c.OverrideBlockSize = true
	require.NoError(t, c.checkOptions(cfg))
}

// An option that a job or a request does not give comes from the
// configuration, and if it is not there either, from the default.
func TestCompleteOptions(t *testing.T) {
	var opts DiffOptions
	opts.Complete(nil)
	want := DiffOptions{
		BlockSize:         config.DefaultBlockSize,
		ConcurrencyFactor: config.DefaultConcurrencyFactor,
	}
	require.Equal(t, want, opts)

	opts = DiffOptions{}
	opts.Complete(&config.Config{})
	require.Equal(t, want, opts)

	cfg := &config.Config{TableDiff: config.DiffConfig{
		DiffBlockSize: 5000, ConcurrencyFactor: 0.25,
	}}
	opts = DiffOptions{}
	opts.Complete(cfg)
	require.Equal(t, DiffOptions{BlockSize: 5000, ConcurrencyFactor: 0.25}, opts)

	given := DiffOptions{BlockSize: 700, ConcurrencyFactor: 2}
	opts = given
	opts.Complete(cfg)
	require.Equal(t, given, opts)
}

// A run of a schedule has every option of the command, and its own task ID.
func TestCloneForScheduleKeepsOptions(t *testing.T) {
	var opts DiffOptions
	v := reflect.ValueOf(&opts).Elem()
	for i := range v.NumField() {
		switch f := v.Field(i); f.Kind() {
		case reflect.String:
			f.SetString("x")
		case reflect.Bool:
			f.SetBool(true)
		case reflect.Int:
			f.SetInt(7)
		case reflect.Float64:
			f.SetFloat(0.7)
		case reflect.Pointer:
			f.Set(reflect.ValueOf(intPtr(7)))
		default:
			t.Fatalf("the test cannot fill %s", v.Type().Field(i).Name)
		}
	}
	store := taskstore.StoreOptions{SkipDBUpdate: true, TaskStorePath: "/tmp/store.db"}

	td, sd, rd := NewTableDiffTask(), NewSchemaDiffTask(), NewRepsetDiffTask()
	for _, c := range []*DiffCommand{&td.DiffCommand, &sd.DiffCommand, &rd.DiffCommand} {
		c.ClusterName = "c"
		c.DiffOptions = opts
		c.Nodes = "n1,n2"
		c.StoreOptions = store
	}
	sd.SkipTables, sd.SkipFile = "a,b", "skip.txt"
	rd.SkipTables, rd.SkipFile = "s.a,s.b", "skip.txt"
	type ctxKey struct{}
	ctx := context.WithValue(context.Background(), ctxKey{}, 1)
	for _, pair := range [][2]*TableSetCommand{
		{&sd.TableSetCommand, &sd.CloneForSchedule(ctx).TableSetCommand},
		{&rd.TableSetCommand, &rd.CloneForSchedule(ctx).TableSetCommand},
	} {
		require.Equal(t, pair[0].SkipTables, pair[1].SkipTables)
		require.Equal(t, pair[0].SkipFile, pair[1].SkipFile)
	}
	for name, pair := range map[string][2]*DiffCommand{
		"table-diff":  {&td.DiffCommand, &td.CloneForSchedule(ctx).DiffCommand},
		"schema-diff": {&sd.DiffCommand, &sd.CloneForSchedule(ctx).DiffCommand},
		"repset-diff": {&rd.DiffCommand, &rd.CloneForSchedule(ctx).DiffCommand},
	} {
		t.Run(name, func(t *testing.T) {
			original, clone := pair[0], pair[1]
			require.Equal(t, "c", clone.ClusterName)
			require.Equal(t, opts, clone.DiffOptions)
			require.Equal(t, "n1,n2", clone.Nodes)
			require.Equal(t, store, clone.StoreOptions)
			require.Equal(t, ctx, clone.Ctx)
			require.Equal(t, original.TaskType, clone.TaskType)
			require.NotEqual(t, original.TaskID, clone.TaskID)
		})
	}
}
