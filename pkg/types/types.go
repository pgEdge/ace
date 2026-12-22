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

package types

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"
)

type ClusterConfig struct {
	JSONVersion string `json:"json_version"`
	ClusterName string `json:"cluster_name"`
	LogLevel    string `json:"log_level"`
	UpdateDate  string `json:"update_date"`
	PGEdge      struct {
		PGVersion int         `json:"pg_version"`
		AutoStart string      `json:"auto_start"`
		Spock     SpockConfig `json:"spock"`
		Databases []Database  `json:"databases"`
	} `json:"pgedge"`
	NodeGroups []NodeGroup `json:"node_groups"`
}

type SpockConfig struct {
	SpockVersion string `json:"spock_version"`
	AutoDDL      string `json:"auto_ddl"`
}

type Database struct {
	DBName      string `json:"db_name"`
	DBUser      string `json:"db_user"`
	DBPassword  string `json:"db_password"`
	SSLMode     string `json:"ssl_mode"`
	SSLCert     string `json:"ssl_cert"`
	SSLKey      string `json:"ssl_key"`
	SSLRootCert string `json:"ssl_root_cert"`
}

type NodeGroup struct {
	SSH struct {
		OSUser     string `json:"os_user"`
		PrivateKey string `json:"private_key"`
	} `json:"ssh"`
	Name      string `json:"name"`
	IsActive  string `json:"is_active"`
	PublicIP  string `json:"public_ip"`
	PrivateIP string `json:"private_ip"`
	Port      string `json:"port"`
	Path      string `json:"path"`
}

type Task struct {
	ClusterName string
	TaskID      string
	TaskType    string
	TaskStatus  string
	TaskContext string
	StartedAt   time.Time
	FinishedAt  time.Time
	TimeTaken   float64
}

type DerivedFields struct {
	ClusterNodes     []map[string]any
	Schema           string
	Table            string
	Key              []string
	Cols             []string
	ConnParams       []string
	Database         Database
	NodeList         []string
	HostMap          map[string]string
	TableList        []string
	ColTypes         map[string]map[string]string
	SimplePrimaryKey bool
	PKeyTypes        map[string]string
}

// DiffFormatVersion is the version of the diff report format this build
// writes. Increment it when the meaning of the stored rows changes, so that
// a reader can tell an old report from a new one.
//
//	0: a report without the format_version field, written before the field
//	   existed. A scalar numeric value can have trailing zeros ("7.50"), as
//	   the driver printed it.
//	1: values as the pgx driver decoded them, with driver structs turned into
//	   plain values. A scalar numeric value has no trailing zeros ("7.5"),
//	   because the row fetch wrapped it in trim_scale(), as the row hash did.
//	2: a numeric value keeps its scale ("7.50"), as the server prints it.
//	   The row hash has no trim_scale() either, so 7.5 and 7.50 are
//	   different values.
//	3: every value of a column of the table is the text that the output
//	   function of its type gives, as a JSON string, or null for NULL. The
//	   client does not convert a value to a Go type and back.
//	4: rows are matched by the value::text of their key columns, not by
//	   the output of the type, and generated columns are left out.
const DiffFormatVersion = 4

// DiffOutput holds the structured diff data.
type DiffOutput struct {
	// FormatVersion is the version of the report format. A report without this
	// field is version 0.
	FormatVersion int                       `json:"format_version"`
	NodeDiffs     map[string]DiffByNodePair `json:"diffs"` // Key: "nodeA/nodeB" (sorted names)
	Summary       DiffSummary               `json:"summary"`
}

// CheckFormatVersion returns an error if this build cannot use the report:
// it was written by another ACE with another format.
func (d DiffOutput) CheckFormatVersion() error {
	return CheckFormatVersion(d.FormatVersion)
}

// CheckFormatVersion returns an error if this build cannot use rows of the
// format version, the version of a diff report or the row format version of
// a diff result. The keys of an older version do not match the keys of the
// rows that ACE reads now, so the diff must run again.
func CheckFormatVersion(version int) error {
	if version > DiffFormatVersion {
		return fmt.Errorf("unsupported diff report format version %d: this ACE reads version %d",
			version, DiffFormatVersion)
	}
	if version < DiffFormatVersion {
		return fmt.Errorf("the diff report has format version %d, written by an older ACE; this ACE reads version %d, run the diff again",
			version, DiffFormatVersion)
	}
	return nil
}

// DiffByNodePair holds the differing rows for a pair of nodes.
// The keys in the DiffOutput.Diffs map will be "nodeX/nodeY",
// and the Node1/Node2 fields here will store rows corresponding to nodeX and nodeY respectively.
type DiffByNodePair struct {
	Rows map[string][]OrderedMap `json:"rows"` // Keyed by actual node name e.g. "n1", "n2"
	// RowHashes holds, for each node, the row hash of each row in Rows, in
	// the same order, as hex text. A report can leave it out.
	RowHashes map[string][]string `json:"row_hashes,omitempty"`
}

// DiffSummary provides metadata about the diff operation.
type DiffSummary struct {
	Schema                string         `json:"schema"`
	Table                 string         `json:"table"`
	TableFilter           string         `json:"table_filter,omitempty"`
	Nodes                 []string       `json:"nodes"`
	BlockSize             int            `json:"block_size"`
	CompareUnitSize       int            `json:"compare_unit_size"`
	ConcurrencyFactor     float64        `json:"concurrency_factor"`
	MaxDiffRows           int64          `json:"max_diff_rows"`
	StartTime             string         `json:"start_time"`
	EndTime               string         `json:"end_time"`
	TimeTaken             string         `json:"time_taken"`
	DiffRowsCount         map[string]int `json:"diff_rows_count"` // Key: "nodeA/nodeB", Value: count of differing rows
	DiffRowLimitReached   bool           `json:"diff_row_limit_reached"`
	TotalRowsChecked      int64          `json:"total_rows_checked"` // Rows of the anchor node in the compared ranges
	InitialRangesCount    int            `json:"initial_ranges_count"`
	MismatchedRangesCount int            `json:"mismatched_ranges_count"`
	PrimaryKey            []string       `json:"primary_key"`
	EffectiveFilter       string         `json:"effective_filter,omitempty"`
	AgainstOrigin         string         `json:"against_origin,omitempty"`
	AgainstOriginResolved string         `json:"against_origin_resolved,omitempty"`
	Until                 string         `json:"until,omitempty"`
	OriginOnly            bool           `json:"origin_only,omitempty"`
	// CommitTSTracked is false if the run did not read the commit timestamps
	// and the origins of the rows, because track_commit_timestamp was off on
	// a node. Then commit_ts and node_origin are null in every row. If it is
	// true, a null commit_ts means that the server has no timestamp for this
	// row. A result without the field was made with the timestamps.
	CommitTSTracked *bool `json:"commit_ts_tracked,omitempty"`
	// CDCSkippedNodes lists nodes whose pre-diff CDC drain was skipped because
	// the replication slot was held by another consumer (typically a running
	// mtree listen, but possibly a concurrent bounded mtree operation sharing
	// the node's slot). The comparison for those nodes is best-effort and may
	// omit their most recent changes, so divergence can be under-reported.
	CDCSkippedNodes []string `json:"cdc_skipped_nodes,omitempty"`
	// StaleBlocksRefreshed counts, per node pair, mismatched Merkle-tree blocks
	// that row comparison resolved as false positives (stale hashes, no data
	// differences) and that the diff refreshed from live data in place.
	StaleBlocksRefreshed map[string]int `json:"stale_blocks_refreshed,omitempty"`
	// Slicer describes how ACE cut the table into blocks.
	Slicer *SlicerSummary `json:"slicer,omitempty"`
}

// HasCommitTS reports whether the run read the commit timestamps and the
// origins of the rows.
func (s *DiffSummary) HasCommitTS() bool {
	return s.CommitTSTracked == nil || *s.CommitTSTracked
}

// SlicerSummary describes how ACE cut the table into blocks on the anchor
// node and the catalog values it chose from.
type SlicerSummary struct {
	// Requested is auto, cutter or sample; Method is cutter or sample.
	Requested string `json:"requested"`
	Method    string `json:"method"`
	Reason    string `json:"reason"`
	// KeyCorrelation is the largest |pg_stats.correlation| over the primary
	// key columns. It is absent when a key column has no statistics.
	KeyCorrelation *float64 `json:"key_correlation,omitempty"`
	// NotAllVisible is the estimated share of heap pages that are not
	// all-visible, from 0 to 1.
	NotAllVisible *float64 `json:"not_all_visible,omitempty"`
	// SamplePercent is the TABLESAMPLE SYSTEM rate of the sample method.
	SamplePercent float64 `json:"sample_percent,omitempty"`
	// SamplePageShare is the share of sampled keys on the same heap page as
	// the key before them in key order. It is absent when ACE did not read
	// a sample.
	SamplePageShare *float64 `json:"sample_page_share,omitempty"`
}

// DiffPairs returns the number of node pairs that have differing rows.
func (s DiffSummary) DiffPairs() int {
	n := 0
	for _, c := range s.DiffRowsCount {
		if c > 0 {
			n++
		}
	}
	return n
}

type KVPair struct {
	Key   string
	Value any
}

type OrderedMap []KVPair

func (om OrderedMap) MarshalJSON() ([]byte, error) {
	var buf bytes.Buffer
	buf.WriteString("{")
	for i, kv := range om {
		if i != 0 {
			buf.WriteString(",")
		}

		key, err := json.Marshal(kv.Key)
		if err != nil {
			return nil, err
		}
		buf.Write(key)
		buf.WriteString(":")

		val, err := json.Marshal(kv.Value)
		if err != nil {
			return nil, err
		}
		buf.Write(val)
	}
	buf.WriteString("}")
	return buf.Bytes(), nil
}

func (om *OrderedMap) UnmarshalJSON(data []byte) error {
	if string(data) == "null" {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()

	t, err := dec.Token()
	if err != nil {
		return err
	}
	if d, ok := t.(json.Delim); !ok || d != '{' {
		return fmt.Errorf("expected '{' at start of JSON object, got %v", t)
	}

	var kvs []KVPair
	for dec.More() {
		t, err := dec.Token()
		if err != nil {
			return err
		}
		key, ok := t.(string)
		if !ok {
			return fmt.Errorf("expected string key, got %v", t)
		}

		var value any
		if err := dec.Decode(&value); err != nil {
			return err
		}
		kvs = append(kvs, KVPair{Key: key, Value: value})
	}

	t, err = dec.Token()
	if err != nil {
		return err
	}
	if d, ok := t.(json.Delim); !ok || d != '}' {
		return fmt.Errorf("expected '}' at end of JSON object, got %v", t)
	}

	*om = kvs
	return nil
}

func (om OrderedMap) Get(key string) (any, bool) {
	for _, kv := range om {
		if kv.Key == key {
			return kv.Value, true
		}
	}
	return nil, false
}

// NodePairDiff is a more detailed breakdown of differences for a single pair, often used internally during comparison.
type NodePairDiff struct {
	Node1OnlyRows []map[string]any
	Node2OnlyRows []map[string]any
	ModifiedRows  []struct {
		Pkey      string
		Node1Data map[string]any
		Node2Data map[string]any
	}
}

// SpockSubscription holds information about a spock subscription.
type SpockSubscription struct {
	SubName string `json:"sub_name"`
	// ProviderNode is the spock node_name this subscription replicates FROM
	// (resolved from sub_origin); used to match reciprocal subscriptions by node
	// identity instead of by the user-overridable subscription name.
	ProviderNode    string   `json:"provider_node"`
	SubEnabled      bool     `json:"sub_enabled"`
	ReplicationSets []string `json:"replication_sets"`
}

// SpockDiffOutput represents the result of a spock-diff operation.
type SpockDiffOutput struct {
	SpockConfigs map[string]any           `json:"spock_config"`
	Diffs        map[string]SpockPairDiff `json:"diffs"`
}

// SpockPairDiff represents the diff result for a pair of nodes.
type SpockPairDiff struct {
	Mismatch bool            `json:"mismatch"`
	Message  string          `json:"message"`
	Details  SpockDiffDetail `json:"details,omitempty"`
}

// SpockDiffDetail holds the detailed differences between two nodes' spock configurations.
type SpockDiffDetail struct {
	Subscriptions   SubscriptionDiff   `json:"subscriptions"`
	ReplicationSets ReplicationSetDiff `json:"replication_sets"`
}

// SubscriptionDiff highlights differences in subscriptions between two nodes.
type SubscriptionDiff struct {
	MissingOnNode1 []string           `json:"missing_on_node1"`
	MissingOnNode2 []string           `json:"missing_on_node2"`
	Different      []SubscriptionPair `json:"different"`
}

// SubscriptionPair shows a subscription that exists on both nodes but has different properties.
type SubscriptionPair struct {
	Name  string            `json:"name"`
	Node1 SpockSubscription `json:"node1"`
	Node2 SpockSubscription `json:"node2"`
}

// RepSetInfo holds information about a replication set.
type RepSetInfo struct {
	SetName string   `json:"set_name"`
	Tables  []string `json:"tables"`
}

// ReplicationSetDiff highlights differences in replication sets.
type ReplicationSetDiff struct {
	TablePlacementDiffs []TableRepSetDiff `json:"table_placement_differences"`
}

// TableRepSetDiff details which replication set a table belongs to on each node if they differ.
type TableRepSetDiff struct {
	TableName   string `json:"table_name"`
	Node1RepSet string `json:"node1_repset"`
	Node2RepSet string `json:"node2_repset"`
}

// ReplicationSetPair shows a replication set that exists on both nodes but has different tables.
type ReplicationSetPair struct {
	Name  string     `json:"name"`
	Node1 RepSetInfo `json:"node1"`
	Node2 RepSetInfo `json:"node2"`
}

// ColumnType holds the name and data type of a column.
type ColumnType struct {
	ColumnName string `db:"column_name"`
	DataType   string `db:"data_type"`
}

// UserPrivileges describes the privileges a user has.
type UserPrivileges struct {
	TableSelect bool `db:"table_select"`
	TableCreate bool `db:"table_create"`
	TableInsert bool `db:"table_insert"`
	TableUpdate bool `db:"table_update"`
	TableDelete bool `db:"table_delete"`
	SchemaUsage bool `db:"schema_usage"`
	// ColumnSelect is true when SELECT is granted on at least one column.
	// With TableSelect false, it means the grants are per column.
	ColumnSelect bool `db:"column_select"`
}

// SelectHint explains a missing table-level SELECT when the grants are per
// column, and is empty otherwise. Append it to a missing-SELECT error.
func (p *UserPrivileges) SelectHint() string {
	if p.TableSelect || !p.ColumnSelect {
		return ""
	}
	return " (SELECT is granted on individual columns only; ACE needs SELECT on the whole table)"
}

// SpockNodeAndSubInfo contains information about a spock node and its subscription.
type SpockNodeAndSubInfo struct {
	NodeID             int64    `db:"node_id"`
	NodeName           string   `db:"node_name"`
	Location           *string  `db:"location"`
	Country            *string  `db:"country"`
	SubID              int64    `db:"sub_id"`
	SubName            string   `db:"sub_name"`
	SubEnabled         bool     `db:"sub_enabled"`
	SubReplicationSets []string `db:"sub_replication_sets"`
	SubOriginName      string   `db:"sub_origin_name"`
}

// SpockRepSetInfo contains information about a replication set.
type SpockRepSetInfo struct {
	SetName string   `db:"set_name"`
	RelName []string `db:"relname"`
}

// PkeyColumnType holds the name and data type of a primary key column.
// Note: The query for this does not have aliases, so scanning relies on column order.
type PkeyColumnType struct {
	ColumnName string
	DataType   string
}

// KeyText is a key value: the text of every key column, the output of its
// type on the server. nil is no value, an open bound of a block.
type KeyText []string

// UnmarshalJSON reads a key value from an array. A string is the text of a
// column. A number or a boolean is taken as its literal text, which is the
// output of the type for these values. An empty array or an array of nulls
// is an open bound.
func (k *KeyText) UnmarshalJSON(b []byte) error {
	var raw []json.RawMessage
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	if len(raw) == 0 {
		*k = nil
		return nil
	}
	out := make(KeyText, len(raw))
	nulls := 0
	for i, r := range raw {
		r = bytes.TrimSpace(r)
		switch {
		case bytes.Equal(r, []byte("null")):
			nulls++
			continue
		case len(r) > 0 && r[0] == '"':
			if err := json.Unmarshal(r, &out[i]); err != nil {
				return err
			}
		case len(r) > 0 && (r[0] == '[' || r[0] == '{'):
			return fmt.Errorf("a key value in JSON must be a string, a number or a boolean, got %s", r)
		default:
			out[i] = string(r)
		}
	}
	switch nulls {
	case 0:
		*k = out
	case len(raw):
		*k = nil
	default:
		return fmt.Errorf("a key value in JSON has a null column: %s", b)
	}
	return nil
}

// BlockRange is a leaf of a Merkle tree: its position and its key range
// [RangeStart, RangeEnd).
type BlockRange struct {
	NodePosition int64   `db:"node_position"`
	RangeStart   KeyText `db:"range_start"`
	RangeEnd     KeyText `db:"range_end"`
}

// BlockRangeWithCount is a leaf with the number of its rows.
type BlockRangeWithCount struct {
	NodePosition int64    `db:"node_position"`
	RangeStart   []string `db:"range_start"`
	RangeEnd     []string `db:"range_end"`
	Count        int64    `db:"count"`
}

// RootNode represents the root of the Merkle tree.
type RootNode struct {
	NodePosition int64  `db:"node_position"`
	NodeHash     []byte `db:"node_hash"`
}

// NodeChild represents a child of a node in the Merkle tree.
type NodeChild struct {
	NodeLevel    int    `db:"node_level"`
	NodePosition int64  `db:"node_position"`
	NodeHash     []byte `db:"node_hash"`
}

// LeafRange represents the start and end of a leaf's range.
//
// Each bound holds the text of every key column, the output of its type on
// the node. nil is an open side: the first leaf has no lower bound and the
// last leaf has no upper bound.
type LeafRange struct {
	RangeStart []string `db:"range_start"`
	RangeEnd   []string `db:"range_end"`
}

// MtreeMetadata represents a row in the ace_mtree_metadata table.
type MtreeMetadata struct {
	SchemaName  string    `db:"schema_name"`
	TableName   string    `db:"table_name"`
	TotalRows   int64     `db:"total_rows"`
	BlockSize   int       `db:"block_size"`
	NumBlocks   int       `db:"num_blocks"`
	IsComposite bool      `db:"is_composite"`
	LastUpdated time.Time `db:"last_updated"`
}
