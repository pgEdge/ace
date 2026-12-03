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

package integration

import (
	"context"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// boundTypeCase is a primary key type whose block bounds PR #224 does not test:
// citext (a dynamic OID the driver does not know, compared case-insensitively),
// interval, a domain over a base type, and numeric with a NaN value. setup runs
// on both nodes before the table is made.
type boundTypeCase struct {
	name      string
	pkType    string
	setup     []string
	drop      []string
	valuesSQL string // distinct values of pkType, one per generated row
}

func boundTypeCases() []boundTypeCase {
	g := fmt.Sprintf("generate_series(1, %d) g", pkeyTypeRowCount)
	dropDomain := "DROP DOMAIN IF EXISTS " + testSchema + ".bound_dom CASCADE"
	return []boundTypeCase{
		{
			name:   "citext",
			pkType: "CITEXT",
			setup:  []string{"CREATE EXTENSION IF NOT EXISTS citext"},
			// Mixed case, so the bounds really are compared case-insensitively:
			// md5 alone is all lower case and would sort like plain text.
			valuesSQL: "SELECT (CASE WHEN g % 2 = 0 THEN upper(md5(g::text)) ELSE md5(g::text) END)::citext FROM " + g,
		},
		{
			name:      "interval",
			pkType:    "INTERVAL",
			valuesSQL: "SELECT (g * 977 || ' seconds')::interval FROM " + g,
		},
		{
			name:      "domain_over_int",
			pkType:    testSchema + ".bound_dom",
			setup:     []string{dropDomain, "CREATE DOMAIN " + testSchema + ".bound_dom AS integer"},
			drop:      []string{dropDomain},
			valuesSQL: "SELECT (g * 7919)::integer FROM " + g,
		},
		{
			// NaN is the largest numeric, so it sorts last and lands in the
			// last leaf, which has no upper bound. The leaf-hash check after
			// the build is what catches a NaN hashed differently on the two
			// nodes; the diff count would not, since the rows are equal.
			name:      "numeric_with_nan",
			pkType:    "NUMERIC",
			valuesSQL: fmt.Sprintf("SELECT CASE WHEN g = %d THEN 'NaN'::numeric ELSE (g * 7919)::numeric / 97 END FROM %s", pkeyTypeRowCount, g),
		},
	}
}

// TestMtreeBoundTypesExtra cuts each table into several blocks and diverges
// rows in the interior, so the block bounds of these key types really are cut,
// carried as text, sorted and compared. A bound that did not round-trip, or a
// comparison done on the wrong text, would move a boundary and the diff would
// not find exactly the diverged rows.
func TestMtreeBoundTypesExtra(t *testing.T) {
	ctx := context.Background()
	env := newSpockEnv()
	pools := []*pgxpool.Pool{env.N1Pool, env.N2Pool}

	for _, tc := range boundTypeCases() {
		t.Run(tc.name, func(t *testing.T) {
			tableName := "mtree_bound_" + tc.name
			qualified := fmt.Sprintf("%s.%s", testSchema, tableName)
			safe := pgx.Identifier{testSchema, tableName}.Sanitize()

			for _, pool := range pools {
				for _, s := range tc.setup {
					_, err := pool.Exec(ctx, s) // nosemgrep
					require.NoError(t, err)
				}
				_, err := pool.Exec(ctx, fmt.Sprintf( // nosemgrep
					"CREATE TABLE IF NOT EXISTS %s (id %s PRIMARY KEY, val TEXT)", safe, tc.pkType))
				require.NoError(t, err)
			}
			t.Cleanup(func() {
				for _, pool := range pools {
					execOK(t, ctx, pool, "DROP TABLE IF EXISTS "+safe+" CASCADE") // nosemgrep
					for _, d := range tc.drop {
						execOK(t, ctx, pool, d) // nosemgrep
					}
				}
			})

			for _, pool := range pools {
				_, err := pool.Exec(ctx, fmt.Sprintf( // nosemgrep
					"INSERT INTO %s (id, val) SELECT v, 'same' FROM (%s) s(v)", safe, tc.valuesSQL))
				require.NoError(t, err)
				_, err = pool.Exec(ctx, "ANALYZE "+safe) // nosemgrep
				require.NoError(t, err)
			}
			t.Cleanup(func() { removeDiffResults(t, qualified) })

			task := env.newMerkleTreeTask(t, qualified, []string{env.ServiceN1, env.ServiceN2})
			task.BlockSize = 100
			task.OverrideBlockSize = true
			require.NoError(t, task.RunChecks(false))
			require.NoError(t, task.MtreeInit())
			t.Cleanup(func() { assert.NoError(t, task.MtreeTeardown()) })
			require.NoError(t, task.BuildMtree())

			// These cases only test bounds if the table is cut into several
			// blocks. A regression to one block would still find the nine
			// differences through a whole-table compare, but check no bound.
			n1Leaves, n1Digest := mtreeLeaves(t, ctx, env.N1Pool, tableName)
			_, n2Digest := mtreeLeaves(t, ctx, env.N2Pool, tableName)
			require.Greater(t, n1Leaves, 1,
				"the tree must have more than one block, or the bounds are never compared")
			// Both nodes hold the same rows here, so every leaf must hash the
			// same. The diff count would not catch a leaf that hashes
			// differently when its rows are in fact equal (it counts differing
			// rows, not mismatched leaves), so the leaf hashes are compared
			// directly. This is where an inconsistently hashed value, such as
			// NaN in the last leaf, would show up.
			require.Equal(t, n1Digest, n2Digest, "both nodes must hash every leaf the same")

			tag, err := env.N1Pool.Exec(ctx, fmt.Sprintf( // nosemgrep
				`WITH ranked AS (SELECT id, row_number() OVER (ORDER BY id) AS rn FROM %s)
				 UPDATE %s SET val = 'diverged'
				 WHERE id IN (SELECT id FROM ranked WHERE rn BETWEEN %d AND %d AND rn %% %d = 0)`,
				safe, safe, pkeyTypeDivergeFrom, pkeyTypeDivergeTo, pkeyTypeDivergeEvery))
			require.NoError(t, err)
			require.EqualValues(t, pkeyTypeDivergedRows, tag.RowsAffected(),
				"the divergence must land in the interior blocks")

			var reached int
			require.NoError(t, env.N2Pool.QueryRow(ctx, // nosemgrep
				"SELECT count(*) FROM "+safe+" WHERE val = 'diverged'").Scan(&reached))
			require.Zero(t, reached, "the change must not have reached the peer node")

			require.NoError(t, task.DiffMtree())
			total := 0
			for _, c := range task.DiffResult.Summary.DiffRowsCount {
				total += c
			}
			require.Equal(t, pkeyTypeDivergedRows, total,
				"%d rows differ, so the diff must report exactly that many", pkeyTypeDivergedRows)
		})
	}
}

// mtreeLeaves returns the number of leaves (blocks) of the tree on pool for
// table, and a digest of the leaf hashes in block order. Two nodes with the
// same rows must give the same digest.
func mtreeLeaves(t *testing.T, ctx context.Context, pool *pgxpool.Pool, table string) (count int, digest string) {
	t.Helper()
	mtreeTable := pgx.Identifier{config.Cfg.MTree.Schema, fmt.Sprintf("ace_mtree_%s_%s", testSchema, table)}.Sanitize()
	require.NoError(t, pool.QueryRow(ctx, // nosemgrep
		`SELECT count(*),
		        coalesce(string_agg(node_position::text || ':' || encode(leaf_hash, 'hex'), ',' ORDER BY node_position), '')
		 FROM `+mtreeTable+` WHERE node_level = 0`).Scan(&count, &digest))
	return count, digest
}
