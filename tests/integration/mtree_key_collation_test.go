package integration

// Trees whose key column has another collation than the database.
//
// The leaves are cut in the order of the primary key index, which is the
// order of the collation of the key column. The bound columns of the tree
// must have the same collation: CDC finds the leaf of a changed key, the
// renumbering after a split sorts the leaves, and the rebalance counts the
// rows of a leaf, all by comparisons with the stored bounds. With the default
// collation of the database on the bounds, CDC marks another leaf dirty and
// the diff misses the change, and the rebalance of a composite key fails.

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pgedge/ace/db/queries"
	"github.com/pgedge/ace/internal/consistency/mtree"
	"github.com/pgedge/ace/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// keyCollationCase is a key type with a collation other than the database
// one. {coll} in setup and ddl is the collation of the key, {schema} the test
// schema. base makes the rows of both nodes from g = 1..2000; extra makes
// rows on n2 for g = 600..1899 that sort next to the base rows.
type keyCollationCase struct {
	name       string
	setup      []string
	ddl        string
	key        []string
	base       string
	extra      string
	collatable bool
	// noCDC makes the rows differ before the build: the diff then finds
	// them by the leaf hashes of the build, without CDC, and the test
	// stops after this diff.
	noCDC bool
}

// keyCollationText is a key whose first letter alternates case, so that a
// byte order and a linguistic order disagree on almost every pair of keys.
const keyCollationText = "CASE WHEN g % 2 = 0 THEN chr(65 + g % 26) ELSE chr(97 + g % 26) END || lpad(g::text, 6, '0')"

// keyCollationCases covers each way a key column gets its collation and its
// cast type: a column COLLATE, a composite key, a domain with a collation
// inside and outside a composite key, a column COLLATE over a domain, and
// keys whose cast type has no length.
func keyCollationCases() []keyCollationCase {
	gen := " FROM generate_series(1, 2000) g"
	genExtra := " FROM generate_series(600, 1899) g"
	return []keyCollationCase{
		{
			name:       "text",
			ddl:        "(id text COLLATE {coll} PRIMARY KEY, v text)",
			key:        []string{"id"},
			base:       "SELECT " + keyCollationText + ", 'v'" + gen,
			extra:      "SELECT " + keyCollationText + " || 'x', 'v'" + genExtra,
			collatable: true,
		},
		{
			name:       "composite",
			ddl:        "(n int, id text COLLATE {coll}, v text, PRIMARY KEY (n, id))",
			key:        []string{"n", "id"},
			base:       "SELECT g % 3, " + keyCollationText + ", 'v'" + gen,
			extra:      "SELECT g % 3, " + keyCollationText + " || 'x', 'v'" + genExtra,
			collatable: true,
		},
		{
			// The key type of the tree has the base type for the domain
			// column, so a row of the table is a record of other field
			// types; the rebalance compares such rows with the bounds.
			name:       "composite_domain",
			setup:      []string{"CREATE DOMAIN {schema}.coll_key_text AS text COLLATE {coll}"},
			ddl:        "(n int, id {schema}.coll_key_text, v text, PRIMARY KEY (n, id))",
			key:        []string{"n", "id"},
			base:       "SELECT g % 3, " + keyCollationText + ", 'v'" + gen,
			extra:      "SELECT g % 3, " + keyCollationText + " || 'x', 'v'" + genExtra,
			collatable: true,
		},
		{
			name:       "domain",
			setup:      []string{"CREATE DOMAIN {schema}.coll_key_text AS text COLLATE {coll}"},
			ddl:        "(id {schema}.coll_key_text PRIMARY KEY, v text)",
			key:        []string{"id"},
			base:       "SELECT " + keyCollationText + ", 'v'" + gen,
			extra:      "SELECT " + keyCollationText + " || 'x', 'v'" + genExtra,
			collatable: true,
		},
		{
			name:       "column_collate_over_domain",
			setup:      []string{"CREATE DOMAIN {schema}.coll_plain_text AS text"},
			ddl:        "(id {schema}.coll_plain_text COLLATE {coll} PRIMARY KEY, v text)",
			key:        []string{"id"},
			base:       "SELECT " + keyCollationText + ", 'v'" + gen,
			extra:      "SELECT " + keyCollationText + " || 'x', 'v'" + genExtra,
			collatable: true,
		},
		{
			name:       "char",
			ddl:        "(id char(8) COLLATE {coll} PRIMARY KEY, v text)",
			key:        []string{"id"},
			base:       "SELECT " + keyCollationText + ", 'v'" + gen,
			extra:      "SELECT " + keyCollationText + " || 'x', 'v'" + genExtra,
			collatable: true,
		},
		{
			// XXX CDC casts a simple key to the bare name of its type, and
			// bit is bit(1), so CDC cannot find the leaf of a bit(16) key;
			// here the rows differ before the build.
			name:  "bit",
			ddl:   "(id bit(16) PRIMARY KEY, v text)",
			key:   []string{"id"},
			base:  "SELECT g::bit(16), 'v'" + gen,
			extra: "SELECT (g + 30000)::bit(16), 'v'" + genExtra,
			noCDC: true,
		},
	}
}

// otherKeyCollation returns a collation that orders mixed-case text in
// another way than the default collation of the database.
func otherKeyCollation(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	var collate string
	require.NoError(t, pool.QueryRow(context.Background(),
		"SELECT datcollate FROM pg_database WHERE datname = current_database()").Scan(&collate))
	if collate == "C" || collate == "POSIX" {
		return `"en_US.utf8"`
	}
	return `"C"`
}

// mtreeDiffRows returns the number of differing rows of a finished diff.
func mtreeDiffRows(task *mtree.MerkleTreeTask) int {
	total := 0
	for _, n := range task.DiffResult.Summary.DiffRowsCount {
		total += n
	}
	return total
}

// A tree of a key with another collation than the database gets bound
// columns of the cast type and the collation of the key. CDC, the split of
// leaves and the rebalance then find every changed row, and a tree whose
// bound column has another type on one node is refused until the column
// gets its type back.
func TestMtreeKeyCollationOtherThanDatabase(t *testing.T) {
	ctx := context.Background()
	for _, tc := range keyCollationCases() {
		t.Run(tc.name, func(t *testing.T) {
			env := newSpockEnv()
			coll := otherKeyCollation(t, env.N1Pool)
			fill := strings.NewReplacer("{coll}", coll, "{schema}", testSchema).Replace
			for _, pool := range env.pools() {
				for _, sql := range tc.setup {
					sql = fill(sql)
					_, err := pool.Exec(ctx, sql) // nosemgrep
					require.NoError(t, err, sql)
				}
			}
			t.Cleanup(func() {
				for _, pool := range env.pools() {
					for _, d := range []string{"coll_key_text", "coll_plain_text"} {
						execOK(t, context.Background(), pool, "DROP DOMAIN IF EXISTS "+testSchema+"."+d+" CASCADE") // nosemgrep
					}
				}
			})
			tableName := "mtree_key_coll_" + tc.name
			qualified, safe := newUnreplicatedTable(t, env, tableName, fill(tc.ddl))
			for _, pool := range env.pools() {
				_, err := pool.Exec(ctx, "INSERT INTO "+safe+" "+tc.base) // nosemgrep
				require.NoError(t, err)
			}
			analyzeTable(t, env, safe)

			// onRanked runs a statement on n1 for the rows whose rank in the
			// key order matches cond, and returns the number of these rows.
			onRanked := func(stmt, cond string) int {
				tag, err := env.N1Pool.Exec(ctx, fmt.Sprintf( // nosemgrep
					`WITH ranked AS (SELECT %[2]s, row_number() OVER (ORDER BY %[2]s) AS rn FROM %[1]s) `+stmt+
						` WHERE %[3]s AND `+cond,
					safe, strings.Join(tc.key, ", "), keyJoin(tc.key)))
				require.NoError(t, err)
				return int(tag.RowsAffected())
			}
			update := func(cond string) int {
				return onRanked("UPDATE %[1]s t SET v = 'diverged' FROM ranked r", cond)
			}
			// Rows added on n2 next to existing keys split the leaves of n2.
			addRows := func() int {
				_, err := env.N2Pool.Exec(ctx, "INSERT INTO "+safe+" "+tc.extra) // nosemgrep
				require.NoError(t, err)
				return 1300
			}
			diff := func(rebalance bool) int {
				task := env.newMerkleTreeTask(t, qualified, []string{env.ServiceN1, env.ServiceN2})
				task.Rebalance = rebalance
				require.NoError(t, task.RunChecks(false))
				require.NoError(t, task.DiffMtree())
				return mtreeDiffRows(task)
			}

			changed := 0
			if tc.noCDC {
				changed = update("r.rn BETWEEN 100 AND 1900 AND r.rn %% 50 = 0") + addRows()
			}

			task := env.newMerkleTreeTask(t, qualified, []string{env.ServiceN1, env.ServiceN2})
			task.BlockSize = 100
			task.OverrideBlockSize = true
			require.NoError(t, task.RunChecks(false))
			require.NoError(t, task.MtreeInit())
			t.Cleanup(func() { assert.NoError(t, task.MtreeTeardown()) })
			require.NoError(t, task.BuildMtree())

			mtreeTable := pgx.Identifier{config.Cfg.MTree.Schema, fmt.Sprintf("ace_mtree_%s_%s", testSchema, tableName)}.Sanitize()
			keyType := pgx.Identifier{config.Cfg.MTree.Schema, fmt.Sprintf("%s_%s_key_type", testSchema, tableName)}.Sanitize()

			// The bound columns have the cast type and the collation of the
			// key columns.
			for _, pool := range env.pools() {
				castTypes, err := queries.GetCastTypes(ctx, pool, testSchema, tableName)
				require.NoError(t, err)
				collations, err := queries.GetCollations(ctx, pool, testSchema, tableName)
				require.NoError(t, err)
				want, err := queries.KeyBoundTypes(tc.key, castTypes, collations)
				require.NoError(t, err)
				if len(tc.key) == 1 {
					got, err := queries.GetBoundTypes(ctx, pool, mtreeTable)
					require.NoError(t, err)
					require.Contains(t, got, queries.BoundType{Column: "range_start", Type: want[0]})
					require.Contains(t, got, queries.BoundType{Column: "range_end", Type: want[0]})
				} else {
					got, err := queries.GetBoundTypes(ctx, pool, keyType)
					require.NoError(t, err)
					require.Len(t, got, len(tc.key))
					for i, k := range tc.key {
						require.Equal(t, queries.BoundType{Column: k, Type: want[i]}, got[i])
					}
				}
				if tc.collatable {
					require.Contains(t, want[len(want)-1], "COLLATE pg_catalog."+coll)
				}
			}

			if tc.noCDC {
				require.Equal(t, changed, diff(false))
				return
			}

			// A few rows changed after the build: CDC marks one leaf dirty for
			// each. If it marks another leaf than the leaf of the key, that
			// leaf keeps its old hash and the diff misses the row.
			changed = update("r.rn IN (250, 1050, 1850)")
			require.Equal(t, 3, changed)
			require.Equal(t, changed, diff(false),
				"every changed row must be found; a smaller number means CDC marked another leaf than the leaf of the key")

			changed += addRows()
			require.Equal(t, changed, diff(false))

			leaves := func(pool *pgxpool.Pool) int {
				var n int
				require.NoError(t, pool.QueryRow(ctx,
					"SELECT count(*) FROM "+mtreeTable+" WHERE node_level = 0").Scan(&n)) // nosemgrep
				return n
			}
			require.Greater(t, leaves(env.N2Pool), leaves(env.N1Pool), "only n2 should have split leaves")
			// After the split the positions follow the key order. A simple key
			// is compared in the collation of the key column, so that the
			// check does not depend on the collation of the bound columns.
			next, start := "nxt", "range_start"
			if tc.collatable && len(tc.key) == 1 {
				next, start = "nxt COLLATE "+coll, "range_start COLLATE "+coll
			}
			var unordered int
			require.NoError(t, env.N2Pool.QueryRow(ctx, `SELECT count(*) FROM (
					SELECT range_start, lead(range_start) OVER (ORDER BY node_position) AS nxt
					FROM `+mtreeTable+` WHERE node_level = 0) s
				WHERE `+next+` <= `+start).Scan(&unordered)) // nosemgrep
			require.Zero(t, unordered, "leaf positions must follow the key order")

			// Rows deleted on n1 leave small leaves there, which the rebalance
			// merges; it counts the rows of a leaf by the stored bounds.
			deleted := onRanked("DELETE FROM %[1]s t USING ranked r", "r.rn BETWEEN 1101 AND 1500")
			require.Equal(t, 400, deleted)
			require.Equal(t, changed+deleted, diff(true))

			if tc.name != "text" && tc.name != "composite" {
				return
			}
			// A tree is refused when any one of its bound columns on one node
			// has another type, and used again when the column gets its type
			// back. The attributes of the key type cannot change while the
			// tree table uses the type.
			restore := ""
			if tc.name == "composite" {
				restore = " USING %[1]s::" + keyType
			}
			for _, col := range []string{"range_start", "range_end"} {
				_, err := env.N1Pool.Exec(ctx, fmt.Sprintf(`ALTER TABLE `+mtreeTable+`
					ALTER COLUMN %[1]s TYPE text COLLATE pg_catalog."default" USING %[1]s::text`, col)) // nosemgrep
				require.NoError(t, err)
				old := env.newMerkleTreeTask(t, qualified, []string{env.ServiceN1, env.ServiceN2})
				require.NoError(t, old.RunChecks(false))
				err = old.DiffMtree()
				require.Error(t, err, "a tree with %s of type text must be refused", col)
				require.Contains(t, err.Error(), "run 'mtree teardown-table' and then 'mtree build'")

				back := "text COLLATE pg_catalog." + coll
				if tc.name == "composite" {
					back = keyType
				}
				_, err = env.N1Pool.Exec(ctx, fmt.Sprintf(`ALTER TABLE `+mtreeTable+`
					ALTER COLUMN %[1]s TYPE `+back+restore, col)) // nosemgrep
				require.NoError(t, err)
				again := env.newMerkleTreeTask(t, qualified, []string{env.ServiceN1, env.ServiceN2})
				require.NoError(t, again.RunChecks(false))
				require.NoError(t, again.DiffMtree(), "a tree with %s of its own type again must be used", col)
			}

			if tc.name != "composite" {
				return
			}
			// A key with the same columns in another order cuts its leaves
			// in another order, so the tree is marked as not valid. It stays
			// so when the key gets its order back: only a build makes it
			// valid again.
			setKey := func(cols string) {
				for _, pool := range env.pools() {
					_, err := pool.Exec(ctx, "ALTER TABLE "+safe+" DROP CONSTRAINT "+ // nosemgrep
						pgx.Identifier{tableName + "_pkey"}.Sanitize()+", ADD PRIMARY KEY ("+cols+")")
					require.NoError(t, err)
				}
			}
			setKey("id, n")
			old := env.newMerkleTreeTask(t, qualified, []string{env.ServiceN1, env.ServiceN2})
			require.NoError(t, old.RunChecks(false))
			err := old.DiffMtree()
			require.ErrorIs(t, err, mtree.ErrMtreeInvalid, "a tree of the key (n, id) must be refused for the key (id, n)")
			require.Contains(t, err.Error(), "the primary key was (n, id), now (id, n)")
			setKey("n, id")
			again := env.newMerkleTreeTask(t, qualified, []string{env.ServiceN1, env.ServiceN2})
			require.NoError(t, again.RunChecks(false))
			require.ErrorIs(t, again.DiffMtree(), mtree.ErrMtreeInvalid, "a tree marked as not valid must stay so")
			require.NoError(t, again.BuildMtree())
			require.NoError(t, again.DiffMtree(), "a built tree of the key in its own order must be used")
		})
	}
}

// keyJoin returns the condition that joins the table t with the ranked rows
// r on the key columns.
func keyJoin(key []string) string {
	conds := make([]string, len(key))
	for i, k := range key {
		conds[i] = fmt.Sprintf("t.%[1]s = r.%[1]s", k)
	}
	return strings.Join(conds, " AND ")
}
