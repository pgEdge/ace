package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/pgedge/ace/internal/consistency/diff"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/taskstore"
)

type scheduleSpec struct {
	frequency time.Duration
	cron      string
}

func BuildJobsFromConfig(cfg *config.Config) ([]Job, error) {
	if cfg == nil {
		return nil, fmt.Errorf("scheduler: configuration is not initialised")
	}

	jobDefs := make(map[string]config.JobDef, len(cfg.ScheduleJobs))
	for _, def := range cfg.ScheduleJobs {
		jobDefs[def.Name] = def
	}

	var jobs []Job
	for _, sched := range cfg.ScheduleConfig {
		if !sched.Enabled {
			continue
		}
		def, ok := jobDefs[sched.JobName]
		if !ok {
			return nil, fmt.Errorf("scheduler: job definition %q not found", sched.JobName)
		}
		spec, err := specFromConfig(sched)
		if err != nil {
			return nil, fmt.Errorf("scheduler: job %q: %w", def.Name, err)
		}
		job, err := buildJobFromDefinition(cfg, def, spec)
		if err != nil {
			return nil, fmt.Errorf("scheduler: job %q: %w", def.Name, err)
		}
		jobs = append(jobs, job)
	}

	return jobs, nil
}

func specFromConfig(def config.SchedDef) (scheduleSpec, error) {
	var spec scheduleSpec

	if strings.TrimSpace(def.CrontabSchedule) != "" {
		spec.cron = def.CrontabSchedule
	}
	if strings.TrimSpace(def.RunFrequency) != "" {
		freq, err := ParseFrequency(def.RunFrequency)
		if err != nil {
			return scheduleSpec{}, err
		}
		spec.frequency = freq
	}

	if spec.cron == "" && spec.frequency == 0 {
		return scheduleSpec{}, fmt.Errorf("either run_frequency or crontab_schedule must be set")
	}
	if spec.cron != "" && spec.frequency > 0 {
		return scheduleSpec{}, fmt.Errorf("cannot set both run_frequency and crontab_schedule")
	}

	return spec, nil
}

func buildJobFromDefinition(cfg *config.Config, def config.JobDef, spec scheduleSpec) (Job, error) {
	jobType := strings.ToLower(strings.TrimSpace(def.Type))
	switch {
	case jobType == "table-diff" || (jobType == "" && def.TableName != ""):
		return buildTableDiffJob(cfg, def, spec)
	case jobType == "schema-diff" || (jobType == "" && def.SchemaName != ""):
		return buildSchemaDiffJob(cfg, def, spec)
	case jobType == "repset-diff" || (jobType == "" && def.RepsetName != ""):
		return buildRepsetDiffJob(cfg, def, spec)
	default:
		return Job{}, fmt.Errorf("unable to infer job type; set job.type explicitly")
	}
}

// commonArgs are the arguments that a job of every type has.
type commonArgs struct {
	// Nodes must be utils.AllNodes before the arguments are read: an absent or
	// null argument does not change it, and an empty list is an error.
	Nodes string `json:"nodes"`
	diff.DiffOptions
	taskstore.StoreOptions
}

// apply gives the arguments and the cluster of the job to c.
func (a *commonArgs) apply(cfg *config.Config, def config.JobDef, c *diff.DiffCommand) {
	c.ClusterName = selectCluster(cfg, def.ClusterName)
	c.DiffOptions = a.DiffOptions
	c.Nodes = a.Nodes
	c.Complete(cfg)
	c.StoreOptions = a.StoreOptions
}

// readArgs reads the arguments of the job into dst, a pointer to a struct
// with every argument that a job of its type can have.
func readArgs(def config.JobDef, dst any) error {
	if len(def.Args) == 0 {
		return nil
	}
	data, err := json.Marshal(def.Args)
	if err != nil {
		return fmt.Errorf("args: %w", err)
	}
	if err := utils.DecodeOptions(bytes.NewReader(data), dst); err != nil {
		return fmt.Errorf("args: %w", err)
	}
	return nil
}

// scheduledCommand is a command that can check its options with a
// configuration that is not active.
type scheduledCommand interface {
	diff.Command
	CheckOptions(cfg *config.Config) error
}

// newJob returns a job that takes a new command from newRun for each run,
// because a command holds the state of its run. It returns an error if the
// command cannot use its options with the configuration cfg.
func newJob(cfg *config.Config, def config.JobDef, spec scheduleSpec, kind, target string, newRun func(context.Context) scheduledCommand) (Job, error) {
	if err := newRun(context.Background()).CheckOptions(cfg); err != nil {
		return Job{}, err
	}
	return Job{
		Name:       jobName(def, kind, target),
		Frequency:  spec.frequency,
		Cron:       spec.cron,
		RunOnStart: true,
		Task: func(ctx context.Context) error {
			return diff.Run(newRun(ctx))
		},
	}, nil
}

// buildTableDiffJob returns the job that compares the table of def.
func buildTableDiffJob(cfg *config.Config, def config.JobDef, spec scheduleSpec) (Job, error) {
	if strings.TrimSpace(def.TableName) == "" {
		return Job{}, fmt.Errorf("table_name is required for table-diff jobs")
	}
	var args struct {
		commonArgs
		diff.TableDiffOptions
	}
	args.Nodes = utils.AllNodes
	if err := readArgs(def, &args); err != nil {
		return Job{}, err
	}

	base := diff.NewTableDiffCmd()
	args.apply(cfg, def, &base.DiffCommand)
	base.TableDiffOptions = args.TableDiffOptions
	base.QualifiedTableName = def.TableName
	return newJob(cfg, def, spec, "table-diff", def.TableName,
		func(ctx context.Context) scheduledCommand { return base.CloneForSchedule(ctx) })
}

// buildSchemaDiffJob returns the job that compares the tables of the schema of
// def. It refuses the options that a schedule cannot use.
func buildSchemaDiffJob(cfg *config.Config, def config.JobDef, spec scheduleSpec) (Job, error) {
	if strings.TrimSpace(def.SchemaName) == "" {
		return Job{}, fmt.Errorf("schema_name is required for schema-diff jobs")
	}
	var args struct {
		commonArgs
		diff.TableSetOptions
		diff.SchemaDiffOptions
	}
	args.Nodes = utils.AllNodes
	if err := readArgs(def, &args); err != nil {
		return Job{}, err
	}
	if err := args.CheckSchedule(); err != nil {
		return Job{}, err
	}

	base := diff.NewSchemaDiffTask()
	args.apply(cfg, def, &base.DiffCommand)
	base.TableSetOptions = args.TableSetOptions
	base.SchemaDiffOptions = args.SchemaDiffOptions
	base.SchemaName = def.SchemaName
	return newJob(cfg, def, spec, "schema-diff", def.SchemaName,
		func(ctx context.Context) scheduledCommand { return base.CloneForSchedule(ctx) })
}

// buildRepsetDiffJob returns the job that compares the tables of the
// replication set of def.
func buildRepsetDiffJob(cfg *config.Config, def config.JobDef, spec scheduleSpec) (Job, error) {
	if strings.TrimSpace(def.RepsetName) == "" {
		return Job{}, fmt.Errorf("repset_name is required for repset-diff jobs")
	}
	var args struct {
		commonArgs
		diff.TableSetOptions
	}
	args.Nodes = utils.AllNodes
	if err := readArgs(def, &args); err != nil {
		return Job{}, err
	}

	base := diff.NewRepsetDiffTask()
	args.apply(cfg, def, &base.DiffCommand)
	base.TableSetOptions = args.TableSetOptions
	base.RepsetName = def.RepsetName
	return newJob(cfg, def, spec, "repset-diff", def.RepsetName,
		func(ctx context.Context) scheduledCommand { return base.CloneForSchedule(ctx) })
}

func selectCluster(cfg *config.Config, override string) string {
	if strings.TrimSpace(override) != "" {
		return override
	}
	return strings.TrimSpace(cfg.DefaultCluster)
}

func jobName(def config.JobDef, kind, target string) string {
	if strings.TrimSpace(def.Name) != "" {
		return def.Name
	}
	if target != "" {
		return fmt.Sprintf("%s:%s", kind, target)
	}
	return kind
}
