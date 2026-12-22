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

package config

import (
	"fmt"
	"os"
	"strings"
	"sync"

	"gopkg.in/yaml.v3"
)

// DefaultBlockSize is the number of rows in a block when the user gives no
// block size.
const DefaultBlockSize = 10000

type Config struct {
	DefaultCluster string         `yaml:"default_cluster"`
	Postgres       PostgresConfig `yaml:"postgres"`
	TableDiff      DiffConfig     `yaml:"table_diff"`
	MTree          MTreeConfig    `yaml:"mtree"`
	BlockMap       BlockMapConfig `yaml:"blockmap"`
	Server         ServerConfig   `yaml:"server"`
	// MaxConnections is the number of connections that one table-diff task
	// opens to each node. A value set here is a strict limit for the whole
	// task.
	MaxConnections ConnectionLimits `yaml:"max_connections"`

	ScheduleJobs   []JobDef   `yaml:"schedule_jobs"`
	ScheduleConfig []SchedDef `yaml:"schedule_config"`

	AutoRepair AutoRepairConfig `yaml:"auto_repair_config"`
	CertAuth   CertAuthConfig   `yaml:"cert_auth"`

	DebugMode bool `yaml:"debug_mode"`
}

type PostgresConfig struct {
	StatementTimeout      int    `yaml:"statement_timeout"`  // ms
	ConnectionTimeout     int    `yaml:"connection_timeout"` // s
	ApplicationName       string `yaml:"application_name"`
	TCPKeepalivesIdle     *int   `yaml:"tcp_keepalives_idle"`     // s
	TCPKeepalivesInterval *int   `yaml:"tcp_keepalives_interval"` // s
	TCPKeepalivesCount    *int   `yaml:"tcp_keepalives_count"`
	// MaxParallelWorkersPerGather, if set to 0 or more, is sent as a session
	// setting on every ACE connection. Unset or negative leaves the server's
	// setting in place, and the planner decides on parallel workers.
	MaxParallelWorkersPerGather *int `yaml:"max_parallel_workers_per_gather"`
	// KeepServerSeqscan false (the default) sends enable_seqscan = off on
	// every ACE connection. ACE reads user tables by ranges of the primary
	// key, and with poor statistics the planner can choose a sequential scan
	// of the whole table for a small range. True sends nothing and keeps the
	// server's setting.
	KeepServerSeqscan bool `yaml:"keep_server_seqscan"`
	// ClientConnectionCheckInterval is set as client_connection_check_interval
	// (ms) on every ACE connection. Unset means 5000. A negative value leaves
	// the server's setting alone.
	ClientConnectionCheckInterval *int `yaml:"client_connection_check_interval"`
}

type DiffConfig struct {
	ConcurrencyFactor float64 `yaml:"concurrency_factor"`
	MaxDiffRows       int64   `yaml:"max_diff_rows"`
	MaxHTMLRows       int64   `yaml:"max_html_rows"`
	// MaxHTMLValueLength is the number of characters of a value that the
	// HTML report shows. 0 means the default.
	MaxHTMLValueLength int64 `yaml:"max_html_value_length"`
	MinBlockSize       int   `yaml:"min_diff_block_size"`
	MaxBlockSize       int   `yaml:"max_diff_block_size"`
	// XXX: DiffBlockSize is a legacy name. It has exactly the same meaning
	// as the block_size parameter of the diff commands. Only the HTTP API and
	// the scheduled jobs read it.
	DiffBlockSize int     `yaml:"diff_block_size"`
	MaxCPURatio   float64 `yaml:"max_cpu_ratio"`
	BatchSize     int     `yaml:"diff_batch_size"`
	MaxBatchSize  int     `yaml:"max_diff_batch_size"`
	// CompareUnitSize is no longer used; a run that gets it warns.
	CompareUnitSize int `yaml:"compare_unit_size"`
	// KeyMapMaxMemoryMB limits the memory for the keys of one mismatched
	// block, in megabytes. Not set means the default; 0 means no limit.
	KeyMapMaxMemoryMB *int `yaml:"key_map_max_memory_mb"`
	// MaxConnections is the old name of max_connections.default. It is used
	// only when max_connections.default is not set.
	MaxConnections int `yaml:"max_connections"`
	// BlockTimeout limits one query on one block, in seconds. Unset means
	// 60; 0 means no limit.
	BlockTimeout *int `yaml:"block_timeout"`
	// RunTimeout limits one table-diff run, in seconds. 0 means no limit.
	RunTimeout int `yaml:"run_timeout"`
	// Slicer is the way to cut a table into blocks: auto, cutter or
	// sample. Empty means auto.
	Slicer string `yaml:"slicer"`
}

// BlockSize returns the block size of a diff that comes without one:
// diff_block_size if it is set, or DefaultBlockSize.
func (c *DiffConfig) BlockSize() int {
	if c.DiffBlockSize > 0 {
		return c.DiffBlockSize
	}
	return DefaultBlockSize
}

// DefaultMaxConnections is the number of connections per node when neither
// the command nor the configuration file sets one.
const DefaultMaxConnections = 8

// ConnectionLimits is the max_connections section of the configuration
// file. A value of 0 means "not set".
type ConnectionLimits struct {
	// Default applies to every node that Nodes does not list.
	Default int `yaml:"default"`
	// Nodes maps "<cluster>.<node>" to the value for that node.
	Nodes map[string]int `yaml:"nodes"`
}

// UnmarshalYAML also accepts a single number, "max_connections: 8", as the
// default value.
func (l *ConnectionLimits) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind == yaml.ScalarNode {
		return node.Decode(&l.Default)
	}
	type plain ConnectionLimits
	return node.Decode((*plain)(l))
}

// ConnectionsFor returns the number of connections per node that the file
// sets for node of cluster: the value for "<cluster>.<node>", then
// max_connections.default, then table_diff.max_connections, then
// DefaultMaxConnections. set is false only when the file sets none of them
// and the result is DefaultMaxConnections. c can be nil.
func (c *Config) ConnectionsFor(cluster, node string) (n int, set bool) {
	if c == nil {
		return DefaultMaxConnections, false
	}
	if n := c.MaxConnections.Nodes[cluster+"."+node]; n > 0 {
		return n, true
	}
	if n := c.MaxConnections.Default; n > 0 {
		return n, true
	}
	if n := c.TableDiff.MaxConnections; n > 0 {
		return n, true
	}
	return DefaultMaxConnections, false
}

// CheckConnectionLimits returns an error if a number of connections in the
// file is negative or larger than MaxConnectionsPerNode. c can be nil.
func (c *Config) CheckConnectionLimits() error {
	if c == nil {
		return nil
	}
	if err := checkConnectionCount("max_connections.default", c.MaxConnections.Default); err != nil {
		return err
	}
	if err := checkConnectionCount("table_diff.max_connections", c.TableDiff.MaxConnections); err != nil {
		return err
	}
	for name, n := range c.MaxConnections.Nodes {
		if err := checkConnectionCount("max_connections.nodes."+name, n); err != nil {
			return err
		}
	}
	return nil
}

// MaxConnectionsPerNode is the largest number of connections per node that
// ACE accepts. It is the largest max_connections of PostgreSQL, so a larger
// number cannot be a real limit.
const MaxConnectionsPerNode = 262143

// checkConnectionCount returns an error if n is not between 0 and
// MaxConnectionsPerNode. name is the name of the setting.
func checkConnectionCount(name string, n int) error {
	if n < 0 || n > MaxConnectionsPerNode {
		return fmt.Errorf("%s must be between 0 and %d, got %d", name, MaxConnectionsPerNode, n)
	}
	return nil
}

// BlockMapConfig is the configuration of the blockmap commands. An empty
// name means the default name.
type BlockMapConfig struct {
	// Schema holds every object of blockmap on a node. blockmap init creates
	// it and marks it with a comment, and blockmap teardown drops it with
	// CASCADE.
	Schema          string `yaml:"schema"`
	PublicationName string `yaml:"publication_name"`
	SlotName        string `yaml:"slot_name"`
}

// Default names of the blockmap objects.
const (
	DefaultBlockMapSchema      = "pgedge_ace_blockmap"
	DefaultBlockMapPublication = "ace_blockmap_pub"
	DefaultBlockMapSlot        = "ace_blockmap_slot"
)

// SchemaName returns the schema of blockmap.
func (c BlockMapConfig) SchemaName() string {
	return nameOr(c.Schema, DefaultBlockMapSchema)
}

// Publication returns the publication of blockmap.
func (c BlockMapConfig) Publication() string {
	return nameOr(c.PublicationName, DefaultBlockMapPublication)
}

// Slot returns the replication slot of blockmap.
func (c BlockMapConfig) Slot() string {
	return nameOr(c.SlotName, DefaultBlockMapSlot)
}

// nameOr returns name without surrounding spaces, or def if it is empty.
func nameOr(name, def string) string {
	if n := strings.TrimSpace(name); n != "" {
		return n
	}
	return def
}

type MTreeConfig struct {
	CDC struct {
		SlotName             string `yaml:"slot_name"`
		PublicationName      string `yaml:"publication_name"`
		CDCProcessingTimeout int    `yaml:"cdc_processing_timeout"`
		CDCMetadataFlushSec  int    `yaml:"cdc_metadata_flush_seconds"`
		CDCFlushBatchSize    int    `yaml:"cdc_flush_batch_size"`
		// CDCApplyBatchMs is the longest time, in milliseconds, that CDC
		// collects small transactions into one batch before it applies
		// them in one tree transaction. 0 or a negative value means the
		// default.
		CDCApplyBatchMs int `yaml:"cdc_apply_batch_ms"`
		// AdaptiveDrainFraction and AdaptiveDrainMinChanges tune when a
		// bounded CDC drain escalates a flooded table's UPDATE tracking from
		// per-change dirty-marking to one mark-all-dirty + bulk rehash
		// (inserts/deletes are always tracked per-change: their per-block
		// counters drive block split/merge maintenance). Threshold per
		// table = max(min_changes, fraction * table_row_estimate), counting
		// UPDATEs only. 0 means "use default" (0.01 / 1000); a negative
		// fraction disables escalation entirely.
		AdaptiveDrainFraction   float64 `yaml:"adaptive_drain_fraction"`
		AdaptiveDrainMinChanges int     `yaml:"adaptive_drain_min_changes"`
		// SpoolDir is the directory on the ACE host where mtree listen
		// keeps the changes of a tree whose lock a command holds, until it
		// can apply them. It must be an absolute path. Empty means the
		// ace/spool directory in the configuration directory of the user.
		SpoolDir string `yaml:"spool_dir"`
		// SpoolMaxMB is the size limit of these files of one listener, in
		// MB. It is checked before each batch of changes, so the files can
		// grow past it by one batch. 0 or a negative value means no limit.
		SpoolMaxMB int `yaml:"spool_max_mb"`
	} `yaml:"cdc"`
	Schema string `yaml:"schema"`
	// MaxConnections caps the connection pool per node for mtree build,
	// update and table-diff. The max_connections section of the file does
	// not apply to these commands. One connection holds the tree's
	// transaction and the rest run hash queries, so this also caps the busy
	// backends per node. 0 = derive the worker count from max_cpu_ratio
	// alone.
	MaxConnections int `yaml:"max_connections"`
	Diff           struct {
		MinBlockSize int   `yaml:"min_block_size"`
		BlockSize    int   `yaml:"block_size"`
		MaxBlockSize int   `yaml:"max_block_size"`
		MaxDiffRows  int64 `yaml:"max_diff_rows"`
		MaxHTMLRows  int64 `yaml:"max_html_rows"`
		// MaxHTMLValueLength is the number of characters of a value that
		// the HTML report shows. 0 means the default.
		MaxHTMLValueLength int64 `yaml:"max_html_value_length"`
		// KeyMapMaxMemoryMB limits the memory for the keys of one
		// mismatched block, in megabytes. Not set means the default; 0
		// means no limit.
		KeyMapMaxMemoryMB *int `yaml:"key_map_max_memory_mb"`
	} `yaml:"diff"`
}

type ServerConfig struct {
	ListenAddress string   `yaml:"listen_address"`
	ListenPort    int      `yaml:"listen_port"`
	TLSCertFile   string   `yaml:"tls_cert_file"`
	TLSKeyFile    string   `yaml:"tls_key_file"`
	ClientCRLFile string   `yaml:"client_crl_file"`
	AllowedCNs    []string `yaml:"allowed_common_names"`
	TaskStorePath string   `yaml:"taskstore_path"`
}

type JobDef struct {
	Name        string         `yaml:"name"`
	Type        string         `yaml:"type,omitempty"`
	ClusterName string         `yaml:"cluster_name,omitempty"`
	TableName   string         `yaml:"table_name,omitempty"`
	SchemaName  string         `yaml:"schema_name,omitempty"`
	RepsetName  string         `yaml:"repset_name,omitempty"`
	Args        map[string]any `yaml:"args,omitempty"`
}

type SchedDef struct {
	JobName         string `yaml:"job_name"`
	CrontabSchedule string `yaml:"crontab_schedule,omitempty"`
	RunFrequency    string `yaml:"run_frequency,omitempty"`
	Enabled         bool   `yaml:"enabled"`
}

type AutoRepairConfig struct {
	Enabled         bool   `yaml:"enabled"`
	ClusterName     string `yaml:"cluster_name"`
	DBName          string `yaml:"dbname"`
	PollFrequency   string `yaml:"poll_frequency"`
	RepairFrequency string `yaml:"repair_frequency"`
}

type CertAuthConfig struct {
	UseCertAuth     bool   `yaml:"use_cert_auth"`
	ACEUserCertFile string `yaml:"ace_user_cert_file"`
	ACEUserKeyFile  string `yaml:"ace_user_key_file"`
	CACertFile      string `yaml:"ca_cert_file"`
}

// Cfg holds the loaded config for the whole app.
// Use Get() for any code that runs concurrently with SIGHUP reload; bare
// reads of Cfg are only safe during single-threaded startup.
var Cfg *Config

// CfgPath is the path from which the current config was loaded.
// It is set by Init and used by the SIGHUP reload handler.
var CfgPath string

// cfgMu protects Cfg and CfgPath during live reloads.
var cfgMu sync.RWMutex

// Load reads and parses path into a Config without applying it.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c Config
	if err := yaml.Unmarshal(data, &c); err != nil {
		return nil, err
	}
	return &c, nil
}

// Init loads the config from path and assigns it to the package variables.
func Init(path string) error {
	c, err := Load(path)
	if err != nil {
		return err
	}
	cfgMu.Lock()
	Cfg = c
	CfgPath = path
	cfgMu.Unlock()
	return nil
}

// Reload re-reads the configuration file and returns the parsed result
// without replacing the active config. A new config that renames the
// schema, the publication or the replication slot of ACE, or that changes
// the spool directory, is an error.
func Reload() (*Config, error) {
	cfgMu.RLock()
	path := CfgPath
	cfgMu.RUnlock()
	c, err := Load(path)
	if err != nil {
		return nil, err
	}
	if err := checkStoredNames(Get(), c); err != nil {
		return nil, err
	}
	return c, nil
}

// checkStoredNames returns an error if next names another schema,
// publication, replication slot or spool directory of ACE than cur. These
// objects stay under the old names, and a task that runs during a reload
// must not use one name for some statements and another name for the
// rest. The spool files keep changes that the slot does not send again,
// so a drain in another directory would not find them and would compute
// all hashes of their trees again. ACE uses new names only after a restart.
func checkStoredNames(cur, next *Config) error {
	if cur == nil || next == nil {
		return nil
	}
	for _, n := range []struct{ key, old, new string }{
		{"mtree.schema", cur.MTree.Schema, next.MTree.Schema},
		{"mtree.cdc.publication_name", cur.MTree.CDC.PublicationName, next.MTree.CDC.PublicationName},
		{"mtree.cdc.slot_name", cur.MTree.CDC.SlotName, next.MTree.CDC.SlotName},
		{"blockmap.schema", cur.BlockMap.SchemaName(), next.BlockMap.SchemaName()},
		{"blockmap.publication_name", cur.BlockMap.Publication(), next.BlockMap.Publication()},
		{"blockmap.slot_name", cur.BlockMap.Slot(), next.BlockMap.Slot()},
		{"mtree.cdc.spool_dir", cur.MTree.CDC.SpoolDir, next.MTree.CDC.SpoolDir},
	} {
		if n.old != n.new {
			return fmt.Errorf("%s cannot change while ACE runs (%q to %q); restart ACE to use the new name", n.key, n.old, n.new)
		}
	}
	return nil
}

// Set atomically replaces the active configuration.
func Set(c *Config) {
	cfgMu.Lock()
	Cfg = c
	cfgMu.Unlock()
}

// Get returns the active configuration under a read lock.
// Prefer Get() over reading Cfg directly in code that runs concurrently with
// SIGHUP reload (e.g. the scheduler loop).
func Get() *Config {
	cfgMu.RLock()
	defer cfgMu.RUnlock()
	return Cfg
}

// DefaultCluster returns the trimmed default cluster name from the loaded config.
func DefaultCluster() string {
	c := Get()
	if c == nil {
		return ""
	}
	return strings.TrimSpace(c.DefaultCluster)
}
