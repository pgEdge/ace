package mtree

import (
	"context"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/types"
)

// The ratio is a plain share of the host's cores. Before this the build
// path doubled it, so -m 0.1 on 14 cores started 3 workers instead of 1.
// max_connections caps the pool per node, and one connection of that pool
// is held by the transaction that owns the tree, so workers get one fewer.
func TestWorkerCountIsRatioOfCores(t *testing.T) {
	cases := []struct {
		name     string
		cpus     int
		ratio    float64
		maxConns int
		expect   int
	}{
		{"ratio 0.1 on 14 cores gives 1", 14, 0.1, 0, 1},
		{"ratio 0.5 on 16 cores gives 8", 16, 0.5, 0, 8},
		{"ratio 1.0 on 4 cores gives 4", 4, 1.0, 0, 4},
		{"ratio 0 still gives 1 worker", 8, 0, 0, 1},
		{"rounds like table-diff: 0.5 on 3 cores gives 2", 3, 0.5, 0, 2},
		{"rounds down below the half: 0.1 on 14 cores stays 1", 14, 0.1, 0, 1},
		{"max_connections 3 leaves 2 workers", 16, 0.5, 3, 2},
		{"max_connections above the derived count does not raise it", 16, 0.5, 32, 8},
		{"max_connections 2 on a big host gives 1 worker", 64, 1.0, 2, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := workerCount(tc.cpus, tc.ratio, tc.maxConns); got != tc.expect {
				t.Fatalf("workerCount(%d, %v, %d) = %d, want %d", tc.cpus, tc.ratio, tc.maxConns, got, tc.expect)
			}
		})
	}
}

// The build also runs cutting workers on the reference node, out of the same
// pool as the hash workers and the tree transaction, so under a cap the hash
// workers give way until all three fit, and a cap of 2 is not enough.
func TestBuildWorkerPlanFitsCuttingWorkersUnderCap(t *testing.T) {
	cases := []struct {
		name              string
		cpus              int
		ratio             float64
		maxConns          int
		wantHash, wantCut int
		wantPool          int
		wantErr           bool
	}{
		{"no cap: 8 hash workers, 2 cutting, pool 11", 16, 0.5, 0, 8, 2, 11, false},
		{"cap 4: hash workers give way to one cutter", 16, 0.5, 4, 2, 1, 4, false},
		{"cap 3: one of each beside the transaction", 64, 1.0, 3, 1, 1, 3, false},
		{"cap 2: a build cannot fit", 8, 0.5, 2, 0, 0, 0, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hash, cut, pool, err := buildWorkerPlan(tc.cpus, tc.ratio, tc.maxConns)
			if (err != nil) != tc.wantErr {
				t.Fatalf("buildWorkerPlan(%d, %v, %d) err = %v, wantErr %v", tc.cpus, tc.ratio, tc.maxConns, err, tc.wantErr)
			}
			if hash != tc.wantHash || cut != tc.wantCut || pool != tc.wantPool {
				t.Fatalf("buildWorkerPlan(%d, %v, %d) = %d, %d, %d, want %d, %d, %d",
					tc.cpus, tc.ratio, tc.maxConns, hash, cut, pool, tc.wantHash, tc.wantCut, tc.wantPool)
			}
		})
	}
}

func wantMaxConnsErr(got int) string {
	return fmt.Sprintf("max_connections must be between 2 and 262143 for mtree commands (one connection holds the tree transaction), or 0 to derive from max_cpu_ratio, got %d", got)
}

func TestValidateRejectsBadMaxConnections(t *testing.T) {
	for _, v := range []int{-1, 1, config.MaxConnectionsPerNode + 1, math.MaxInt32 + 2} {
		m := &MerkleTreeTask{MaxCpuRatio: 0.5, MaxConnections: v}
		err := m.validateWorkerLimits(&config.Config{})
		if err == nil || err.Error() != wantMaxConnsErr(v) {
			t.Fatalf("MaxConnections=%d: expected validation error, got %v", v, err)
		}
	}
}

func TestValidateAcceptsMaxConnectionsAtTheLimits(t *testing.T) {
	for _, v := range []int{0, 2, config.MaxConnectionsPerNode} {
		m := &MerkleTreeTask{MaxCpuRatio: 0.5, MaxConnections: v}
		if err := m.validateWorkerLimits(&config.Config{}); err != nil {
			t.Fatalf("MaxConnections=%d: unexpected error: %v", v, err)
		}
	}
}

// A flag value of 0 means "use mtree.max_connections from ace.yaml"; an
// explicit flag value wins over the config.
func TestMaxConnectionsFallsBackToConfig(t *testing.T) {
	cfg := &config.Config{}
	cfg.MTree.MaxConnections = 3

	m := &MerkleTreeTask{MaxCpuRatio: 0.5}
	if err := m.validateWorkerLimits(cfg); err != nil {
		t.Fatal(err)
	}
	if m.MaxConnections != 3 {
		t.Fatalf("MaxConnections = %d, want 3 from config", m.MaxConnections)
	}

	m = &MerkleTreeTask{MaxCpuRatio: 0.5, MaxConnections: 2}
	if err := m.validateWorkerLimits(cfg); err != nil {
		t.Fatal(err)
	}
	if m.MaxConnections != 2 {
		t.Fatalf("MaxConnections = %d, want explicit 2 to win over config", m.MaxConnections)
	}
}

// A bad mtree.max_connections in ace.yaml is a typo, not a request, and
// must not be silently ignored.
func TestValidateRejectsBadMaxConnectionsFromConfig(t *testing.T) {
	for _, v := range []int{1, config.MaxConnectionsPerNode + 1} {
		cfg := &config.Config{}
		cfg.MTree.MaxConnections = v
		m := &MerkleTreeTask{MaxCpuRatio: 0.5}
		err := m.validateWorkerLimits(cfg)
		if err == nil || err.Error() != wantMaxConnsErr(v) {
			t.Fatalf("mtree.max_connections=%d: expected validation error from config, got %v", v, err)
		}
	}
}

// Every pool the mtree commands open, not just the build pool, must honour
// the cap; otherwise update and diff could still exceed it.
func TestConnOptsCarryMaxConnections(t *testing.T) {
	m := &MerkleTreeTask{MaxConnections: 3, ClientRole: "app"}
	if got := m.connOpts().PoolSize; got != 3 {
		t.Fatalf("connOpts().PoolSize = %d, want 3", got)
	}
	if got := m.userConnOpts().PoolSize; got != 3 {
		t.Fatalf("userConnOpts().PoolSize = %d, want 3", got)
	}
	if got := m.userConnOpts().Role; got != "app" {
		t.Fatalf("userConnOpts().Role = %q, want app", got)
	}
}

// The diff opens one pool per node and every phase shares it: traversal,
// range comparison, and the stale-block refresh. So the per-node connection
// count is the cap when one is set, and otherwise one connection per compare
// worker plus one for the transaction that the refresh holds.
func TestDiffPoolSizeIsTheCapOrWorkersPlusOne(t *testing.T) {
	cases := []struct {
		name     string
		workers  int
		maxConns int
		expect   int
	}{
		{"cap set: the pool is the cap", 3, 4, 4},
		{"no cap: one per worker plus one", 8, 0, 9},
		{"one worker and no cap: two connections", 1, 0, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := diffPoolSize(tc.workers, tc.maxConns); got != tc.expect {
				t.Fatalf("diffPoolSize(%d, %d) = %d, want %d", tc.workers, tc.maxConns, got, tc.expect)
			}
		})
	}
}

// Compare workers do not open pools of their own. They use the per-node
// pools the diff opened, so a node without a pool is an error of the diff,
// not a reason to dial the database.
func TestCompareRangesWithoutPoolFailsTheDiff(t *testing.T) {
	m := &MerkleTreeTask{Ctx: context.Background(), MaxCpuRatio: 0.1}
	n1 := types.Node{Name: "n1"}
	n2 := types.Node{Name: "n2"}
	items := []CompareRangesWorkItem{
		{Node1: n1, Node2: n2, Range: queries.KeyRange{Lower: []string{"1"}, Upper: []string{"2"}, UpperClosed: true}},
		{Node1: n1, Node2: n2, Range: queries.KeyRange{Lower: []string{"2"}, Upper: []string{"3"}, LowerOpen: true, UpperClosed: true}, Seq: 1},
	}

	m.CompareRanges(items, map[string]*pgxpool.Pool{})

	err := m.firstCompareErr()
	if err == nil || !strings.Contains(err.Error(), "no connection pool for node n1") {
		t.Fatalf("firstCompareErr() = %v, want the missing pool of n1", err)
	}
	if !m.compareStopped() {
		t.Fatal("after an error the workers must take no more work items")
	}
}
