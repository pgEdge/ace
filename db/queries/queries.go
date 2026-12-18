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

package queries

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"text/template"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/types"
)

// CurrentHashVersion is the version of the hash algorithm used by this build.
// Increment it when a leaf hash changes meaning: the row hash, or the rows a
// leaf covers. mtree update then computes all stored leaf hashes again.
//
// The session settings that change how a value is printed are part of the
// hash too (outputSettings in internal/infra/db). Increment it when they
// change.
//
//	1: string_agg of whole-row ::text, hashed with pgcrypto digest().
//	2: string_agg of per-column concat_ws with trim_scale.
//	3: every connection pins DateStyle, IntervalStyle, TimeZone,
//	   extra_float_digits, bytea_output and lc_monetary. Before this, the
//	   hashes used the defaults of each server, so a timestamptz or money
//	   column could give a different hash for an equal row.
//	4: multiset hash of the sha256 hashes of the rows (see BlockHashAggExpr).
//	   The first leaf has no lower bound (see FirstBlockPosition).
//	5: no trim_scale() on numeric columns: 1.5 and 1.50 give different
//	   hashes, as the server prints them in a different way.
//	6: each column is hashed by the bytes of its value::text in the basis
//	   encoding of the nodes, with its position in the order of
//	   the column names as the seed; the row hash has 64 bits; the block
//	   hash is the sha256 of the row count and the sum of the row hashes;
//	   generated columns are left out. The basis encoding is stored with a
//	   tree, and a tree with another basis is computed again.
const CurrentHashVersion = 6

// blockHashExpr returns the aggregate that combines the row hashes of a
// block, rowHash, into the 32-byte block hash: the sha256 of
// the text "count,sum", where sum is the exact sum of the row hashes.
// sum(bigint) gives a numeric, so the sum does not overflow, and it must not
// be cast back to bigint.
//
// This is a multiset hash: it does not depend on the order of the rows, and
// a row that appears twice counts twice. A XOR of the row hashes does not
// have the second property: two equal rows cancel each other out, so two
// nodes with different pairs of equal rows (a broken unique index on both
// nodes, or the same row in a parent and in a child of an inheritance tree)
// would give the same block hash.
//
// The aggregate state is one count and one sum, whatever the number and the
// width of the rows, so a block of any size stays far below the 1 GB limit
// on one value.
//
// An empty block hashes to 32 zero bytes. A parent node of the tree is the
// XOR of its children, so an empty leaf does not change it.
func blockHashExpr(rowHash string) string {
	return `CASE WHEN count(*) = 0 THEN decode(repeat('00', 32), 'hex') ` +
		`ELSE sha256(convert_to(count(*)::text || ',' || sum(` + rowHash + `)::text, 'UTF8')) END`
}

// HashForm is the way a node computes the hash of a value in the row hash.
// All forms give the same hash for the same value; they differ in cost.
type HashForm int

const (
	// HashFormBytes hashes the bytes of value::text as the node stores
	// them. A node uses it when its encoding is the basis encoding, or
	// SQL_ASCII.
	HashFormBytes HashForm = iota
	// HashFormUTF8 converts value::text to UTF8 before it hashes the bytes.
	// A node uses it when its encoding is not the basis encoding; the basis
	// is then UTF8. It is slower than the bytes form.
	HashFormUTF8
)

const (
	encodingSQLASCII = "SQL_ASCII"
	encodingUTF8     = "UTF8"
)

// HashBasis returns the basis encoding of the row hash for nodes with the
// given server encodings: the encoding whose bytes of value::text the hash
// uses. It is SQL_ASCII if all nodes are SQL_ASCII; else the encoding of the
// nodes that are not SQL_ASCII, if they all have the same one; else UTF8.
// The bytes of a SQL_ASCII node are taken as they are, as bytes of the
// basis encoding.
func HashBasis(encodings []string) string {
	basis := ""
	for _, e := range encodings {
		e = strings.ToUpper(strings.TrimSpace(e))
		if e == encodingSQLASCII {
			continue
		}
		if basis != "" && basis != e {
			return encodingUTF8
		}
		basis = e
	}
	if basis == "" {
		return encodingSQLASCII
	}
	return basis
}

// HashFormFor returns the form of the row hash for a node with the server
// encoding enc when the basis encoding is basis. It returns an error when the
// node cannot give the bytes of the basis encoding: the basis is not UTF8
// and the node has another encoding, which never happens when the basis
// is computed from the encodings of the same nodes.
func HashFormFor(enc, basis string) (HashForm, error) {
	enc = strings.ToUpper(strings.TrimSpace(enc))
	basis = strings.ToUpper(strings.TrimSpace(basis))
	switch {
	case enc == basis || enc == encodingSQLASCII:
		return HashFormBytes, nil
	case basis == encodingUTF8:
		return HashFormUTF8, nil
	default:
		return 0, fmt.Errorf("a node with server encoding %s cannot hash values in the basis encoding %s", enc, basis)
	}
}

// HashForms returns the basis encoding of the row hash for nodes with the
// given server encodings, by node name, the hash form of each node, and a
// warning for each node that has to convert its values to UTF8. A
// non-empty basis, such as the basis encoding of stored hashes, is used as
// it is, and a node that cannot hash its values in it is an error; an empty
// basis means the basis that fits the encodings.
func HashForms(encodings map[string]string, basis string) (string, map[string]HashForm, []string, error) {
	nodes := make([]string, 0, len(encodings))
	for n := range encodings {
		nodes = append(nodes, n)
	}
	sort.Strings(nodes)
	if basis == "" {
		list := make([]string, len(nodes))
		for i, n := range nodes {
			list[i] = encodings[n]
		}
		basis = HashBasis(list)
	}
	forms := make(map[string]HashForm, len(nodes))
	var warnings []string
	for _, n := range nodes {
		form, err := HashFormFor(encodings[n], basis)
		if err != nil {
			return "", nil, nil, fmt.Errorf("node %s: %w", n, err)
		}
		if form == HashFormUTF8 {
			warnings = append(warnings, fmt.Sprintf("node %s: server_encoding is %s, not UTF8. "+
				"Values are converted to UTF8 before hashing, so hashing on this node is slower.", n, encodings[n]))
		}
		forms[n] = form
	}
	return basis, forms, warnings, nil
}

// ServerEncoding returns the server encoding of the database.
func ServerEncoding(ctx context.Context, db DBQuerier) (string, error) {
	var enc string
	if err := db.QueryRow(ctx, "SELECT pg_catalog.current_setting('server_encoding')").Scan(&enc); err != nil {
		return "", fmt.Errorf("query to get the server encoding failed: %w", err)
	}
	return enc, nil
}

// commitTSSQL reports whether the server has commit timestamps. A standby gets
// them from its primary, so its own setting does not count, and no function
// shows the setting of the primary. pg_last_committed_xact() raises SQLSTATE
// 55000 when the server has no commit timestamps. A primary does not call it,
// so that its log has no error for each run of ACE.
const commitTSSQL = `
	SELECT CASE WHEN pg_catalog.pg_is_in_recovery()
		THEN (SELECT pg_catalog.count(*) = 1 FROM pg_catalog.pg_last_committed_xact())
		ELSE pg_catalog.current_setting('track_commit_timestamp')::bool
	END`

// NodesWithoutCommitTS returns the nodes of conns where track_commit_timestamp
// is off, in the order of the names, as text for a message: the name of the
// node, with a note if it is a standby of a primary with the setting off. On
// such a node the server has no commit timestamps and origins of transactions,
// and the functions that read them raise an error.
func NodesWithoutCommitTS[Q DBQuerier](ctx context.Context, conns map[string]Q) ([]string, error) {
	var off []string
	for _, node := range slices.Sorted(maps.Keys(conns)) {
		var on bool
		err := conns[node].QueryRow(ctx, commitTSSQL).Scan(&on)
		var pgErr *pgconn.PgError
		switch {
		case errors.As(err, &pgErr) && pgErr.Code == "55000":
			off = append(off, node+" (a standby, the setting is off on its primary)")
		case err != nil:
			return nil, fmt.Errorf("query to get track_commit_timestamp failed on node %s: %w", node, err)
		case !on:
			off = append(off, node)
		}
	}
	return off, nil
}

// nullMark returns the hash of a NULL in the column at position i of the row
// hash: a constant of the position, splitmix64(i) read as a signed number.
// The constants are a part of the hash version.
func nullMark(i int) int64 {
	z := uint64(i) * 0x9E3779B97F4A7C15
	z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
	z = (z ^ (z >> 27)) * 0x94D049BB133111EB
	z ^= z >> 31
	return int64(z)
}

// FirstBlockPosition is the node_position of the first leaf block. This block
// has no lower bound: it covers every key up to its range_end, also the keys
// below its stored range_start. The SQL templates use the literal 0 for it,
// and every function here that reads block ranges returns a nil start for it.
//
// The bounds come from the reference node only, so another node can have keys
// below the first block's range_start. With a lower bound, no leaf would cover
// these rows.
//
// Invariant: the first leaf has the smallest range_start, and among leaves
// with the same range_start it has the smallest node_position. Leaves are
// numbered again by (range_start, node_position), so it keeps position 0. A
// merge keeps the start of the lower block, and splitBlocks sets the stored
// range_start of the first block to the smallest key of the table before it
// adds split points.
const FirstBlockPosition = 0

// OpenFirstBlockStart returns start, or nil for the first block. A nil start
// means "no lower bound" to every function that builds a range condition.
func OpenFirstBlockStart[T any](nodePosition int64, start []T) []T {
	if nodePosition == FirstBlockPosition {
		return nil
	}
	return start
}

type DBQuerier interface {
	Exec(context.Context, string, ...interface{}) (pgconn.CommandTag, error)
	Query(context.Context, string, ...interface{}) (pgx.Rows, error)
	QueryRow(context.Context, string, ...interface{}) pgx.Row
	SendBatch(context.Context, *pgx.Batch) pgx.BatchResults
}

var validIdentifierRegex = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

func SanitiseIdentifier(ident string) error {
	if !validIdentifierRegex.MatchString(ident) {
		return fmt.Errorf("invalid identifier: %s", ident)
	}
	return nil
}

// CommitTimestampFilter returns a SQL predicate that restricts rows to those
// committed at or before the given timestamp. Frozen rows (where
// pg_xact_commit_timestamp returns NULL after VACUUM FREEZE) are always
// included. Returns an empty string when t is nil.
func CommitTimestampFilter(t *time.Time) string {
	if t == nil {
		return ""
	}
	return fmt.Sprintf("(pg_xact_commit_timestamp(xmin) IS NULL OR pg_xact_commit_timestamp(xmin) <= '%s'::timestamptz)", t.Format(time.RFC3339Nano))
}

func RenderSQL(t *template.Template, data any) (string, error) {
	var buf bytes.Buffer
	if err := t.Execute(&buf, data); err != nil {
		return "", fmt.Errorf("failed to render SQL: %w", err)
	}
	return buf.String(), nil
}

func CreateXORFunction(ctx context.Context, db DBQuerier) error {
	sql, err := RenderSQL(SQLTemplates.CreateXORFunction, nil)
	if err != nil {
		return fmt.Errorf("failed to render CreateXORFunction SQL: %w", err)
	}

	_, err = db.Exec(ctx, sql)
	if err != nil {
		return fmt.Errorf("query to create xor function failed: %w", err)
	}

	return nil
}

func CreateMetadataTable(ctx context.Context, db DBQuerier) error {
	sql, err := RenderSQL(SQLTemplates.CreateMetadataTable, nil)
	if err != nil {
		return fmt.Errorf("failed to render CreateMetadataTable SQL: %w", err)
	}

	_, err = db.Exec(ctx, sql)
	if err != nil {
		return fmt.Errorf("query to create metadata table failed: %w", err)
	}

	return nil
}

func CreateCDCMetadataTable(ctx context.Context, db DBQuerier) error {
	sql, err := RenderSQL(SQLTemplates.CreateCDCMetadataTable, nil)
	if err != nil {
		return fmt.Errorf("failed to render CreateCDCMetadataTable SQL: %w", err)
	}

	_, err = db.Exec(ctx, sql)
	if err != nil {
		return fmt.Errorf("query to create cdc metadata table failed: %w", err)
	}

	return nil
}

func CreateSimpleMtreeTable(ctx context.Context, db DBQuerier, mtreeTable, pkeyType string) error {
	data := map[string]interface{}{
		"MtreeTable": mtreeTable,
		"PkeyType":   pkeyType,
	}

	sql, err := RenderSQL(SQLTemplates.CreateSimpleMtreeTable, data)
	if err != nil {
		return fmt.Errorf("failed to render CreateSimpleMtreeTable SQL: %w", err)
	}

	_, err = db.Exec(ctx, sql)
	if err != nil {
		return fmt.Errorf("query to create simple mtree table for '%s' failed: %w", mtreeTable, err)
	}

	return nil
}

func DropCompositeType(ctx context.Context, db DBQuerier, compositeTypeName string) error {
	data := map[string]interface{}{
		"CompositeTypeName": compositeTypeName,
	}

	sql, err := RenderSQL(SQLTemplates.DropCompositeType, data)
	if err != nil {
		return fmt.Errorf("failed to render DropCompositeType SQL: %w", err)
	}

	_, err = db.Exec(ctx, sql)
	if err != nil {
		return fmt.Errorf("query to drop composite type '%s' failed: %w", compositeTypeName, err)
	}

	return nil
}

func CreateCompositeType(ctx context.Context, db DBQuerier, compositeTypeName, keyTypeColumns string) error {
	data := map[string]interface{}{
		"CompositeTypeName": compositeTypeName,
		"KeyTypeColumns":    keyTypeColumns,
	}

	sql, err := RenderSQL(SQLTemplates.CreateCompositeType, data)
	if err != nil {
		return fmt.Errorf("failed to render CreateCompositeType SQL: %w", err)
	}

	_, err = db.Exec(ctx, sql)
	if err != nil {
		return fmt.Errorf("query to create composite type '%s' failed: %w", compositeTypeName, err)
	}

	return nil
}

func CreateCompositeMtreeTable(ctx context.Context, db DBQuerier, mtreeTable, compositeTypeName string) error {
	data := map[string]interface{}{
		"MtreeTable":        mtreeTable,
		"CompositeTypeName": compositeTypeName,
	}

	sql, err := RenderSQL(SQLTemplates.CreateCompositeMtreeTable, data)
	if err != nil {
		return fmt.Errorf("failed to render CreateCompositeMtreeTable SQL: %w", err)
	}

	_, err = db.Exec(ctx, sql)
	if err != nil {
		return fmt.Errorf("query to create composite mtree table for '%s' failed: %w", mtreeTable, err)
	}

	return nil
}

// ColExpr returns the SQL expression that stands for one column wherever ACE
// reads its value: in the row hash, in the key text and in the row fetch.
//
// col is the column name, not quoted. tableAlias may be empty; the column is
// then not qualified.
func ColExpr(tableAlias, col string) string {
	ref := pgx.Identifier{col}.Sanitize()
	if tableAlias != "" {
		ref = tableAlias + "." + ref
	}
	return ref
}

// TextExpr returns the text of a column as ACE compares values: value::text.
// Two values are identical when their texts are identical, under the output
// settings that every connection pins. For a type without a cast to text,
// the text is the output of the type. For a type with a cast to text, it is
// that cast, as the author of the type defined it: bpchar 'a' and 'a  ' give
// the same text and are identical, while numeric 1.5 and 1.50 give different
// texts and are different.
func TextExpr(tableAlias, col string) string {
	return ColExpr(tableAlias, col) + "::text"
}

// KeyMatchCond returns the condition that the key column col of a row is
// identical to value, an expression of the type of the column, such as a
// parameter $n::type. Together with an equality on the column, which lets
// the server read the primary key index, it finds the row whose key text is
// the text of value. The "C" collation compares the bytes.
func KeyMatchCond(tableAlias, col, value string) string {
	return fmt.Sprintf(`%s COLLATE "C" = (%s)::text`, TextExpr(tableAlias, col), value)
}

// RowHashExpr returns a SQL expression for the 64-bit hash of one row, as a
// bigint. The mtree leaf hash, the table-diff block hash and the row hashes
// of the block diff all use it. If they used different expressions, a leaf
// could differ while every row hash matches, and the diff would not fetch
// the rows of that block.
//
// Each column is hashed by the bytes of its value::text, the text that
// decides whether two values are identical, with its position i as the seed.
// The positions follow the order of the column names, so nodes whose columns
// have another physical order give the same hash. In the bytes form a
// value gives hashtextextended(c::text COLLATE "C", i); in the UTF8 form it
// gives hash_record_extended(ROW(convert_to(c::text, 'UTF8')), i). Both are
// hash_any_extended of the same bytes when the basis encoding is UTF8: a
// record with one field hashes to the hash of that field, and the hash of a
// bytea, or of a text in the "C" collation, is hash_any_extended of its
// bytes. The "C" collation also makes a column with a nondeterministic
// collation hash its bytes. A NULL gives a constant of its position. The
// UTF8 form tests value::text for NULL, not the value: IS NOT NULL is false
// for a composite value with a NULL field, but such a value has a text.
//
// The hashes of the columns are combined with XOR and hashed once more with
// hashint8extended. The XOR is its seed and the hash version its value:
// hashint8extended folds its value to 32 bits, while it mixes all 64 bits
// of the seed, so the row hash keeps 64 bits. The seed of a column
// makes a swap of values between two columns, and equal values in two
// columns, change the hash. The last hash makes the row hash depend on the
// whole row and not on a XOR of independent parts, so a value of one column
// swapped between two rows of a block changes the sum of their hashes.
//
// hash_any_extended reads the bytes in the byte order of the server, so a
// big-endian and a little-endian server give different hashes for the same
// row. The byte order of the nodes is not checked.
//
// tableAlias may be empty; the column names are then not qualified. cols
// must not be empty.
func RowHashExpr(tableAlias string, cols []string, form HashForm) (string, error) {
	if len(cols) == 0 {
		return "", fmt.Errorf("row hash needs at least one column")
	}
	sorted := SortColumns(cols)
	parts := make([]string, len(sorted))
	for i, col := range sorted {
		text := TextExpr(tableAlias, col)
		var h string
		switch form {
		case HashFormBytes:
			h = fmt.Sprintf(`hashtextextended(%s COLLATE "C", %d)`, text, i+1)
		case HashFormUTF8:
			h = fmt.Sprintf(`CASE WHEN %s IS NOT NULL THEN hash_record_extended(ROW(convert_to(%s, 'UTF8')), %d) END`,
				text, text, i+1)
		default:
			return "", fmt.Errorf("unknown hash form %d", form)
		}
		parts[i] = fmt.Sprintf("COALESCE(%s, %d)", h, nullMark(i+1))
	}
	return fmt.Sprintf("hashint8extended(%d, %s)", CurrentHashVersion, strings.Join(parts, " # ")), nil
}

// BlockHashSQL returns the query that computes the hash of one block of
// schema.table from the row hashes of allCols in the form of the node that
// runs it.
//
// mode selects the result type. "TD_BLOCK_HASH" gives the hash as hex text
// and the number of rows in the block for table-diff; "MTREE_LEAF_HASH"
// gives the 32 raw bytes stored in an mtree leaf; "LEAF_HASH_COUNT" gives
// the same bytes and the number of rows in the block. All modes give the
// same hash for the same rows.
//
// where is the condition of the block on the key range and the filter; the
// caller must make sure that it is safe.
func BlockHashSQL(schema, table, mode, where string, allCols []string, form HashForm) (string, error) {
	if err := SanitiseIdentifier(schema); err != nil {
		return "", err
	}
	if err := SanitiseIdentifier(table); err != nil {
		return "", err
	}
	if strings.TrimSpace(where) == "" {
		where = "TRUE"
	}

	var tmpl *template.Template
	switch mode {
	case "TD_BLOCK_HASH":
		tmpl = SQLTemplates.TDBlockHashSQL
	case "MTREE_LEAF_HASH", "LEAF_HASH_COUNT":
		tmpl = SQLTemplates.MtreeLeafHashSQL
	default:
		return "", fmt.Errorf("invalid mode: %s", mode)
	}

	rowHash, err := RowHashExpr("_tbl_", allCols, form)
	if err != nil {
		return "", err
	}

	data := map[string]any{
		"SchemaIdent":   pgx.Identifier{schema}.Sanitize(),
		"TableIdent":    pgx.Identifier{table}.Sanitize(),
		"TableAlias":    "_tbl_",
		"WhereClause":   where,
		"BlockHashExpr": blockHashExpr(rowHash),
		"WithCount":     mode == "LEAF_HASH_COUNT",
	}
	return RenderSQL(tmpl, data)
}

// BlockWhere returns the condition of one block of a table and its
// arguments: the key range r, with castTypes of the node that runs the
// query, and the filter. filter, if not empty, is added as it is; the caller
// must make sure it is safe. The block hash and the row search of a block
// both use this condition, so that they cover the same rows.
func BlockWhere(key []string, castTypes map[string]string, r KeyRange, filter string) (string, []any, error) {
	where, args, err := r.Cond("", key, castTypes, 1)
	if err != nil {
		return "", nil, err
	}
	if f := strings.TrimSpace(filter); f != "" {
		if where == "TRUE" {
			where = "(" + f + ")"
		} else {
			where += " AND (" + f + ")"
		}
	}
	return where, args, nil
}

func GetPrimaryKey(ctx context.Context, db DBQuerier, schema, table string) ([]string, error) {
	sql, err := RenderSQL(SQLTemplates.GetPrimaryKey, nil)
	if err != nil {
		return nil, err
	}
	rows, err := db.Query(ctx, sql, schema, table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var keys []string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	if len(keys) == 0 {
		return nil, nil
	}

	return keys, nil
}

func GetSimplePrimaryKey(ctx context.Context, db DBQuerier, schema, table string) (bool, error) {
	keys, err := GetPrimaryKey(ctx, db, schema, table)
	if err != nil {
		return false, err
	}
	return len(keys) == 1, nil
}

// SortColumns returns a copy of cols in the order that ACE uses for the
// columns of a table on every node: by name, in byte order of the UTF8
// names. The position of a column in the table is not part of the data:
// nodes may have the same columns in another order, for example after
// pg_dump of a table that inherits columns, and logical replication
// matches columns by name. The sort is done here and not by the server,
// so it does not depend on the server encoding or collation.
func SortColumns(cols []string) []string {
	sorted := append([]string(nil), cols...)
	sort.Strings(sorted)
	return sorted
}

// GetColumns returns the column names of a table sorted by name, and the
// type of each column. All nodes with the same set of columns return the
// same list, whatever the position of the columns in the table, so the
// lists of two nodes are compared with plain equality, and rows are read,
// hashed, reported and written in one column order on all nodes. A
// missing table returns no columns and no error.
//
// Generated columns are left out. Their values are computed from the other
// columns, so they are not compared, not hashed and not written by a repair:
// the target node computes them itself. A table whose primary key has a
// generated column returns an error: ACE could not find its rows by the
// key without that column.
func GetColumns(ctx context.Context, db DBQuerier, schema, table string) ([]string, map[string]string, error) {
	sql, err := RenderSQL(SQLTemplates.GetColumns, nil)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to render GetColumns SQL: %w", err)
	}

	rows, err := db.Query(ctx, sql, schema, table)
	if err != nil {
		return nil, nil, fmt.Errorf("query to get columns failed for %s.%s: %w", schema, table, err)
	}
	defer rows.Close()

	var columns []string
	types := make(map[string]string)
	for rows.Next() {
		var columnName, dataType string
		var generated, inKey bool
		if err := rows.Scan(&columnName, &dataType, &generated, &inKey); err != nil {
			return nil, nil, fmt.Errorf("failed to scan column: %w", err)
		}
		if generated && inKey {
			return nil, nil, fmt.Errorf("the primary key of %s.%s has the generated column %s: "+
				"ACE does not compare generated columns, so it does not support such a key", schema, table, columnName)
		}
		if generated {
			continue
		}
		columns = append(columns, columnName)
		types[columnName] = dataType
	}

	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("error iterating over columns: %w", err)
	}

	if len(columns) == 0 {
		return nil, nil, nil
	}

	return SortColumns(columns), types, nil
}

func GetColumnTypes(ctx context.Context, db DBQuerier, schema, table string) (map[string]string, error) {
	_, types, err := GetColumns(ctx, db, schema, table)
	if err != nil {
		return nil, err
	}
	if len(types) == 0 {
		return nil, fmt.Errorf("could not fetch column types for %s.%s", schema, table)
	}
	return types, nil
}

// GetCastTypes returns, for each column of schema.table, the type that ACE
// casts a text value of the column to when it sends the value to the server:
// the type of the column without its type modifier, or, for a domain, the
// base type of the domain without a modifier.
//
// A cast to a type with a modifier can change a value without an error:
// 'abcd'::varchar(3) is 'abc' and 12.345::numeric(5,2) is 12.35. A key cast
// in this way can find another row. Without the modifier the value stays as
// it is, and the comparison with the column is exact. A domain has the
// modifier of its base type, so it is cast to the base type.
//
// The type is printed by format_type with the modifier -1, not NULL: for
// character and bit, NULL gives "character" and "bit", which mean
// character(1) and bit(1), while -1 gives bpchar and "bit" with no length.
//
// A type outside pg_catalog always has its schema in the name. format_type
// omits the schema when the type is visible in the search_path of the
// session that reads the catalog, but the name is used later in other
// sessions: table-repair runs its statements after SET ROLE, and with the
// default search_path "$user", public the schema of the login role may then
// be out of the path. An array of such a type is named by its array type,
// such as "s"._mood, which any session can resolve.
func GetCastTypes(ctx context.Context, db DBQuerier, schema, table string) (map[string]string, error) {
	sql, err := RenderSQL(SQLTemplates.GetCastTypes, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to render GetCastTypes SQL: %w", err)
	}
	rows, err := db.Query(ctx, sql, schema, table)
	if err != nil {
		return nil, fmt.Errorf("query to get cast types failed for %s.%s: %w", schema, table, err)
	}
	defer rows.Close()

	types := make(map[string]string)
	for rows.Next() {
		var col, typ string
		if err := rows.Scan(&col, &typ); err != nil {
			return nil, fmt.Errorf("failed to scan cast type: %w", err)
		}
		types[col] = typ
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over cast types: %w", err)
	}
	if len(types) == 0 {
		return nil, fmt.Errorf("could not fetch cast types for %s.%s", schema, table)
	}
	return types, nil
}

// TODO: add Spock privilege checks.
func CheckUserPrivileges(ctx context.Context, db DBQuerier, username, schema, table string) (*types.UserPrivileges, error) {
	sql, err := RenderSQL(SQLTemplates.CheckUserPrivileges, nil)
	if err != nil {
		return nil, err
	}

	var privileges types.UserPrivileges
	err = db.QueryRow(ctx, sql, username, schema, table).Scan(
		&privileges.TableSelect,
		&privileges.TableCreate,
		&privileges.TableInsert,
		&privileges.TableUpdate,
		&privileges.TableDelete,
		&privileges.SchemaUsage,
		&privileges.ColumnSelect,
	)
	if err != nil {
		return nil, err
	}

	return &privileges, nil
}

func GetSpockNodeAndSubInfo(ctx context.Context, db DBQuerier) ([]types.SpockNodeAndSubInfo, error) {
	sql, err := RenderSQL(SQLTemplates.SpockNodeAndSubInfo, nil)
	if err != nil {
		return nil, err
	}

	rows, err := db.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var infos []types.SpockNodeAndSubInfo
	for rows.Next() {
		var info types.SpockNodeAndSubInfo
		if err := rows.Scan(
			&info.NodeID,
			&info.NodeName,
			&info.Location,
			&info.Country,
			&info.SubID,
			&info.SubName,
			&info.SubEnabled,
			&info.SubReplicationSets,
			&info.SubOriginName,
		); err != nil {
			return nil, err
		}
		infos = append(infos, info)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return infos, nil
}

func GetSpockNodeNames(ctx context.Context, db DBQuerier) (map[string]string, error) {
	sql, err := RenderSQL(SQLTemplates.GetSpockNodeNames, nil)
	if err != nil {
		return nil, err
	}

	rows, err := db.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	names := make(map[string]string)
	for rows.Next() {
		var id, name string
		if err := rows.Scan(&id, &name); err != nil {
			return nil, err
		}
		names[id] = name
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return names, nil
}

func GetSpockOriginLSNForNode(ctx context.Context, db DBQuerier, originNodeName string) (*string, error) {
	sql, err := RenderSQL(SQLTemplates.GetSpockOriginLSNForNode, nil)
	if err != nil {
		return nil, err
	}
	var lsn *string
	if err := db.QueryRow(ctx, sql, originNodeName).Scan(&lsn); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to fetch spock origin lsn: %w", err)
	}
	return lsn, nil
}

func GetSpockSlotLSNForNode(ctx context.Context, db DBQuerier, failedNode string) (*string, error) {
	sql, err := RenderSQL(SQLTemplates.GetSpockSlotLSNForNode, nil)
	if err != nil {
		return nil, err
	}
	var lsn *string
	if err := db.QueryRow(ctx, sql, failedNode).Scan(&lsn); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to fetch spock slot lsn: %w", err)
	}
	return lsn, nil
}

func GetNativeOriginLSNForNode(ctx context.Context, db DBQuerier, originNodeName string) (*string, error) {
	sql, err := RenderSQL(SQLTemplates.GetNativeOriginLSNForNode, nil)
	if err != nil {
		return nil, err
	}
	var lsn *string
	if err := db.QueryRow(ctx, sql, originNodeName).Scan(&lsn); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to fetch native origin lsn: %w", err)
	}
	return lsn, nil
}

func GetNativeSlotLSNForNode(ctx context.Context, db DBQuerier, failedNode string) (*string, error) {
	sql, err := RenderSQL(SQLTemplates.GetNativeSlotLSNForNode, nil)
	if err != nil {
		return nil, err
	}
	var lsn *string
	if err := db.QueryRow(ctx, sql, failedNode).Scan(&lsn); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to fetch native slot lsn: %w", err)
	}
	return lsn, nil
}

func GetReplicationOriginNames(ctx context.Context, db DBQuerier) (map[string]string, error) {
	sql, err := RenderSQL(SQLTemplates.GetReplicationOriginNames, nil)
	if err != nil {
		return nil, err
	}

	rows, err := db.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	names := make(map[string]string)
	for rows.Next() {
		var id, name string
		if err := rows.Scan(&id, &name); err != nil {
			return nil, err
		}
		names[id] = name
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return names, nil
}

// GetNativeNodeOriginNames maps replication origin IDs to subscription names
// for native PG logical replication (no spock). This is the native PG
// equivalent of GetSpockNodeNames.
func GetNativeNodeOriginNames(ctx context.Context, db DBQuerier) (map[string]string, error) {
	sql, err := RenderSQL(SQLTemplates.GetNativeNodeOriginNames, nil)
	if err != nil {
		return nil, err
	}

	rows, err := db.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	names := make(map[string]string)
	for rows.Next() {
		var id, name string
		if err := rows.Scan(&id, &name); err != nil {
			return nil, err
		}
		names[id] = name
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return names, nil
}

func GetNodeOriginNames(ctx context.Context, db DBQuerier) (map[string]string, error) {
	var spockAvailable bool
	err := db.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'spock')").Scan(&spockAvailable)
	if err != nil {
		return nil, fmt.Errorf("detecting spock extension: %w", err)
	}
	if spockAvailable {
		return GetSpockNodeNames(ctx, db)
	}
	return GetNativeNodeOriginNames(ctx, db)
}

func CheckSpockInstalled(ctx context.Context, db DBQuerier) (bool, error) {
	var exists bool
	err := db.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'spock')").Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("detecting spock extension: %w", err)
	}
	return exists, nil
}

func GetSpockRepSetInfo(ctx context.Context, db DBQuerier) ([]types.SpockRepSetInfo, error) {
	sql, err := RenderSQL(SQLTemplates.SpockRepSetInfo, nil)
	if err != nil {
		return nil, err
	}

	rows, err := db.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var infos []types.SpockRepSetInfo
	for rows.Next() {
		var info types.SpockRepSetInfo
		if err := rows.Scan(
			&info.SetName,
			&info.RelName,
		); err != nil {
			return nil, err
		}
		infos = append(infos, info)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return infos, nil
}

func CheckSchemaExists(ctx context.Context, db DBQuerier, schema string) (bool, error) {
	sql, err := RenderSQL(SQLTemplates.CheckSchemaExists, nil)
	if err != nil {
		return false, fmt.Errorf("failed to render CheckSchemaExists SQL: %w", err)
	}

	var exists bool
	err = db.QueryRow(ctx, sql, schema).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("query to check if schema '%s' exists failed: %w", schema, err)
	}

	return exists, nil
}

// CheckTableExists reports whether a relation with the name schema.table
// exists.
func CheckTableExists(ctx context.Context, db DBQuerier, schema, table string) (bool, error) {
	sql, err := RenderSQL(SQLTemplates.CheckTableExists, nil)
	if err != nil {
		return false, fmt.Errorf("failed to render CheckTableExists SQL: %w", err)
	}

	var exists bool
	if err := db.QueryRow(ctx, sql, schema, table).Scan(&exists); err != nil {
		return false, fmt.Errorf("query to check if table '%s.%s' exists failed: %w", schema, table, err)
	}
	return exists, nil
}

// getRelationsInSchema lists the relations of schema whose relkind is one
// of relkinds, sorted by name. kind names them in errors.
func getRelationsInSchema(ctx context.Context, db DBQuerier, schema, kind string, relkinds []string) ([]string, error) {
	sql, err := RenderSQL(SQLTemplates.GetRelationsInSchema, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to render GetRelationsInSchema SQL: %w", err)
	}

	rows, err := db.Query(ctx, sql, schema, relkinds)
	if err != nil {
		return nil, fmt.Errorf("query to get %s in schema '%s' failed: %w", kind, schema, err)
	}
	defer rows.Close()

	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("failed to scan %s name: %w", kind, err)
		}
		names = append(names, name)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over %s: %w", kind, err)
	}

	return names, nil
}

// GetTablesInSchema lists the heap and partitioned tables in a schema.
// Partitions are heap tables, so they are listed too.
func GetTablesInSchema(ctx context.Context, db DBQuerier, schema string) ([]string, error) {
	return getRelationsInSchema(ctx, db, schema, "tables", []string{"r", "p"})
}

// GetForeignTablesInSchema lists the foreign tables in a schema so callers
// can say which tables a schema diff skipped.
func GetForeignTablesInSchema(ctx context.Context, db DBQuerier, schema string) ([]string, error) {
	return getRelationsInSchema(ctx, db, schema, "foreign tables", []string{"f"})
}

func GetViewsInSchema(ctx context.Context, db DBQuerier, schema string) ([]string, error) {
	return getRelationsInSchema(ctx, db, schema, "views", []string{"v"})
}

func GetFunctionsInSchema(ctx context.Context, db DBQuerier, schema string) ([]string, error) {
	sql, err := RenderSQL(SQLTemplates.GetFunctionsInSchema, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to render GetFunctionsInSchema SQL: %w", err)
	}

	rows, err := db.Query(ctx, sql, schema)
	if err != nil {
		return nil, fmt.Errorf("query to get functions in schema '%s' failed: %w", schema, err)
	}
	defer rows.Close()

	var functions []string
	for rows.Next() {
		var funcName string
		if err := rows.Scan(&funcName); err != nil {
			return nil, fmt.Errorf("failed to scan function name: %w", err)
		}
		functions = append(functions, funcName)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over functions: %w", err)
	}

	return functions, nil
}

// IndexName is the name of an index and the name of its table.
type IndexName struct {
	Name  string
	Table string
}

// GetIndicesInSchema lists the indexes in a schema, each with its table.
func GetIndicesInSchema(ctx context.Context, db DBQuerier, schema string) ([]IndexName, error) {
	sql, err := RenderSQL(SQLTemplates.GetIndicesInSchema, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to render GetIndicesInSchema SQL: %w", err)
	}

	rows, err := db.Query(ctx, sql, schema)
	if err != nil {
		return nil, fmt.Errorf("query to get indices in schema '%s' failed: %w", schema, err)
	}
	defer rows.Close()

	var indices []IndexName
	for rows.Next() {
		var idx IndexName
		if err := rows.Scan(&idx.Name, &idx.Table); err != nil {
			return nil, fmt.Errorf("failed to scan index name: %w", err)
		}
		indices = append(indices, idx)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over indices: %w", err)
	}

	return indices, nil
}

func CheckRepSetExists(ctx context.Context, db DBQuerier, repSet string) (bool, error) {
	sql, err := RenderSQL(SQLTemplates.CheckRepSetExists, nil)
	if err != nil {
		return false, fmt.Errorf("failed to render CheckRepSetExists SQL: %w", err)
	}

	var exists bool
	err = db.QueryRow(ctx, sql, repSet).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("query to check if rep set '%s' exists failed: %w", repSet, err)
	}

	return exists, nil
}

// QualifiedName is a relation's schema and name kept apart, so a schema or
// name containing a dot cannot be mistaken for the separator.
type QualifiedName struct {
	Schema string
	Name   string
}

// String renders schema.name without quoting, the form the rest of ACE
// passes around as a qualified table name.
func (q QualifiedName) String() string {
	return q.Schema + "." + q.Name
}

// GetTablesInRepSet lists the relations Spock has in a replication set.
func GetTablesInRepSet(ctx context.Context, db DBQuerier, repSet string) ([]QualifiedName, error) {
	sql, err := RenderSQL(SQLTemplates.GetTablesInRepSet, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to render GetTablesInRepSet SQL: %w", err)
	}

	rows, err := db.Query(ctx, sql, repSet)
	if err != nil {
		return nil, fmt.Errorf("query to get tables in rep set '%s' failed: %w", repSet, err)
	}
	defer rows.Close()

	var tables []QualifiedName
	for rows.Next() {
		var q QualifiedName
		if err := rows.Scan(&q.Schema, &q.Name); err != nil {
			return nil, fmt.Errorf("failed to scan table name: %w", err)
		}
		tables = append(tables, q)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over tables: %w", err)
	}

	return tables, nil
}

func GetRowCountEstimate(ctx context.Context, db DBQuerier, schema, table string) (int64, error) {
	sql, err := RenderSQL(SQLTemplates.EstimateRowCount, nil)
	if err != nil {
		return 0, fmt.Errorf("failed to render EstimateRowCount SQL: %w", err)
	}

	var count int64
	err = db.QueryRow(ctx, sql, schema, table).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("query to get row count estimate for '%s.%s' failed: %w", schema, table, err)
	}

	return count, nil
}

func GetPkeyColumnTypes(ctx context.Context, db DBQuerier, schema, table string, pkeys []string) (map[string]string, error) {
	sql, err := RenderSQL(SQLTemplates.GetPkeyColumnTypes, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to render GetPkeyColumnTypes SQL: %w", err)
	}

	rows, err := db.Query(ctx, sql, schema, table, pkeys)
	if err != nil {
		return nil, fmt.Errorf("query to get pkey column types for '%s.%s' failed: %w", schema, table, err)
	}
	defer rows.Close()

	types := make(map[string]string)
	for rows.Next() {
		var colName, colType string
		if err := rows.Scan(&colName, &colType); err != nil {
			return nil, fmt.Errorf("failed to scan pkey column type: %w", err)
		}
		types[colName] = colType
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over pkey column types: %w", err)
	}

	return types, nil
}

// ColumnDescriptor is one column's structural properties for schema
// structure comparison. It excludes attnum: column order is not part of
// structural identity, and callers must not rely on row order for anything
// but display.
type ColumnDescriptor struct {
	Table    string
	Name     string
	TypeOID  uint32 // this node's own type OID; local-only lookup key for domain/range/composite/enum descriptors, see GetColumnDescriptors
	TypeMod  int32
	TypeText string
	// TypeNamespace/TypeName/TypeKind are the portable identity of the
	// column's type (namespace.typname plus typtype); structural comparison
	// keys on these fields.
	TypeNamespace string
	TypeName      string
	TypeKind      string // 'b' base | 'd' domain | 'e' enum | 'r' range | 'c' composite
	NotNull       bool
	Identity      string // '' | 'a' (always) | 'd' (by default)
	Generated     string // '' | 's' (stored)
	Options       string // attoptions without pg_attver, sorted and comma-joined so apply order cannot differ; opaque to this layer
	CollNamespace string
	CollName      string
	CollProvider  string
	// CollVersion is the version the catalog recorded for this collation,
	// not the version of the collation library in use now; see
	// GetColumnDescriptors' SQL and GetDatabaseLocale.
	CollVersion string
	DefaultExpr string
}

// GetColumnDescriptors reads the structural properties of every live column
// of the given tables in one round trip. See the GetColumnDescriptors SQL
// template for exactly which catalog fields are read and why.
func GetColumnDescriptors(ctx context.Context, db DBQuerier, schema string, tables []string) (map[string][]ColumnDescriptor, error) {
	sql, err := RenderSQL(SQLTemplates.GetColumnDescriptors, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to render GetColumnDescriptors SQL: %w", err)
	}

	rows, err := db.Query(ctx, sql, schema, tables)
	if err != nil {
		return nil, fmt.Errorf("query to get column descriptors for schema %q failed: %w", schema, err)
	}
	defer rows.Close()

	result := make(map[string][]ColumnDescriptor)
	for rows.Next() {
		var c ColumnDescriptor
		if err := rows.Scan(&c.Table, &c.Name, &c.TypeOID, &c.TypeMod, &c.TypeText,
			&c.TypeNamespace, &c.TypeName, &c.TypeKind,
			&c.NotNull, &c.Identity, &c.Generated, &c.Options,
			&c.CollNamespace, &c.CollName, &c.CollProvider, &c.CollVersion,
			&c.DefaultExpr); err != nil {
			return nil, fmt.Errorf("failed to scan column descriptor: %w", err)
		}
		result[c.Table] = append(result[c.Table], c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over column descriptors: %w", err)
	}
	return result, nil
}

// ReplicaIdentityDescriptor is the table's row-identity mode together with
// the key the mode resolves to. KeyColumns/KeyOpclasses describe the primary
// key when ReplicaIdentity is "d" and the designated index when it is "i";
// both are empty for "f" (the whole row is the identity) and "n" (there is
// none), which ReplicaIdentity itself already says.
type ReplicaIdentityDescriptor struct {
	Table           string
	ReplicaIdentity string // "d" default | "n" nothing | "f" full | "i" specific index
	KeyColumns      []string
	KeyOpclasses    []string
	// KeyLength is the designated index's indnkeyatts. It must equal
	// len(KeyColumns): the query joins each key column to pg_attribute and
	// pg_opclass, and a join that fails would drop a column from the key
	// silently, turning a real key difference into an apparent match.
	KeyLength int
}

// GetReplicaIdentityKey reads each table's replica identity mode and, when
// it names an explicit index, that index's key columns and operator
// classes, in index-column order.
func GetReplicaIdentityKey(ctx context.Context, db DBQuerier, schema string, tables []string) (map[string]ReplicaIdentityDescriptor, error) {
	sql, err := RenderSQL(SQLTemplates.GetReplicaIdentityKey, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to render GetReplicaIdentityKey SQL: %w", err)
	}

	rows, err := db.Query(ctx, sql, schema, tables)
	if err != nil {
		return nil, fmt.Errorf("query to get replica identity keys for schema %q failed: %w", schema, err)
	}
	defer rows.Close()

	result := make(map[string]ReplicaIdentityDescriptor)
	for rows.Next() {
		var d ReplicaIdentityDescriptor
		if err := rows.Scan(&d.Table, &d.ReplicaIdentity, &d.KeyColumns, &d.KeyOpclasses, &d.KeyLength); err != nil {
			return nil, fmt.Errorf("failed to scan replica identity descriptor: %w", err)
		}
		// A short key is a wrong key, and a wrong key that still compares
		// equal to the other node's is worse than an error. See KeyLength.
		if len(d.KeyColumns) != d.KeyLength || len(d.KeyOpclasses) != d.KeyLength {
			return nil, fmt.Errorf(
				"replica identity key for table %q resolved to %d column(s) and %d operator class(es), but the index declares %d key column(s)",
				d.Table, len(d.KeyColumns), len(d.KeyOpclasses), d.KeyLength)
		}
		result[d.Table] = d
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over replica identity descriptors: %w", err)
	}
	return result, nil
}

// ConstraintDescriptor is one PRIMARY KEY, UNIQUE, CHECK, FOREIGN KEY or
// EXCLUDE constraint. It deliberately has no Name field: PostgreSQL invents
// names for unnamed constraints, so identical constraints on two nodes can
// carry different names with no structural difference at all. Comparison
// must go by Definition.
type ConstraintDescriptor struct {
	Table      string
	Type       string // "p" | "u" | "c" | "f" | "x"
	Definition string
	Deferrable bool
	Validated  bool
}

// GetConstraintDescriptors reads every PRIMARY KEY, UNIQUE, CHECK, FOREIGN
// KEY and EXCLUDE constraint on the given tables.
func GetConstraintDescriptors(ctx context.Context, db DBQuerier, schema string, tables []string) (map[string][]ConstraintDescriptor, error) {
	sql, err := RenderSQL(SQLTemplates.GetConstraintDescriptors, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to render GetConstraintDescriptors SQL: %w", err)
	}

	rows, err := db.Query(ctx, sql, schema, tables)
	if err != nil {
		return nil, fmt.Errorf("query to get constraint descriptors for schema %q failed: %w", schema, err)
	}
	defer rows.Close()

	result := make(map[string][]ConstraintDescriptor)
	for rows.Next() {
		var c ConstraintDescriptor
		if err := rows.Scan(&c.Table, &c.Type, &c.Definition, &c.Deferrable, &c.Validated); err != nil {
			return nil, fmt.Errorf("failed to scan constraint descriptor: %w", err)
		}
		result[c.Table] = append(result[c.Table], c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over constraint descriptors: %w", err)
	}
	return result, nil
}

// PartitionDescriptor says whether a table is itself a partition (and of
// what bound) and/or is itself partitioned (and by what key). Empty strings
// mean "not applicable", not "unknown".
type PartitionDescriptor struct {
	Table          string
	PartitionBound string
	PartitionKey   string
}

// GetPartitionDescriptors reads partition bound and partition key
// information for the given tables.
func GetPartitionDescriptors(ctx context.Context, db DBQuerier, schema string, tables []string) (map[string]PartitionDescriptor, error) {
	sql, err := RenderSQL(SQLTemplates.GetPartitionDescriptors, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to render GetPartitionDescriptors SQL: %w", err)
	}

	rows, err := db.Query(ctx, sql, schema, tables)
	if err != nil {
		return nil, fmt.Errorf("query to get partition descriptors for schema %q failed: %w", schema, err)
	}
	defer rows.Close()

	result := make(map[string]PartitionDescriptor)
	for rows.Next() {
		var d PartitionDescriptor
		if err := rows.Scan(&d.Table, &d.PartitionBound, &d.PartitionKey); err != nil {
			return nil, fmt.Errorf("failed to scan partition descriptor: %w", err)
		}
		result[d.Table] = d
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over partition descriptors: %w", err)
	}
	return result, nil
}

// DomainDescriptor is what a domain (pg_type.typtype = 'd') constrains,
// resolved one level of typbasetype deep. BaseTypeNamespace/BaseTypeName/
// BaseTypeMod carry the same portable (namespace, name, typmod) shape as a
// column's own type, so the same comparison logic applies to both. OID
// appears only as the map key (see GetDomainDescriptors); it is local to
// this node.
type DomainDescriptor struct {
	Namespace         string
	Name              string
	BaseTypeNamespace string
	BaseTypeName      string
	// BaseTypeKind is the base type's typtype, part of its identity: see
	// GetDomainDescriptors' base_kind.
	BaseTypeKind string
	BaseTypeMod  int32
	// BaseTypeText is the base type as format_type prints it, modifier
	// included, for display (e.g. "character varying(20)"); nothing
	// compares it (see GetDomainDescriptors).
	BaseTypeText string
	NotNull      bool
	Default      string
	Checks       []string // CHECK definitions, sorted by definition text (see GetDomainDescriptors)
}

// GetDomainDescriptors resolves every domain named by oids, keyed by that
// OID. oids must come from this node's own GetColumnDescriptors result
// (or a recursive domain-of-domain lookup on this node); the map keys are
// local to this node — DomainDescriptor's fields are what get compared
// across nodes.
func GetDomainDescriptors(ctx context.Context, db DBQuerier, oids []uint32) (map[uint32]DomainDescriptor, error) {
	result := make(map[uint32]DomainDescriptor)
	if len(oids) == 0 {
		return result, nil
	}

	sql, err := RenderSQL(SQLTemplates.GetDomainDescriptors, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to render GetDomainDescriptors SQL: %w", err)
	}

	rows, err := db.Query(ctx, sql, oids)
	if err != nil {
		return nil, fmt.Errorf("query to get domain descriptors failed: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var oid uint32
		var d DomainDescriptor
		if err := rows.Scan(&oid, &d.Namespace, &d.Name, &d.BaseTypeNamespace, &d.BaseTypeName,
			&d.BaseTypeKind, &d.BaseTypeMod, &d.BaseTypeText, &d.NotNull, &d.Default,
			&d.Checks); err != nil {
			return nil, fmt.Errorf("failed to scan domain descriptor: %w", err)
		}
		result[oid] = d
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over domain descriptors: %w", err)
	}
	return result, nil
}

// RangeDescriptor is what makes a range type (pg_type.typtype = 'r') mean
// what it means: its element type and the collation/opclass/functions that
// order and canonicalise it. Canonical/SubtypeDiff are already portable
// text (see GetRangeDescriptors — printed via ::regprocedure::text), not
// OIDs.
type RangeDescriptor struct {
	Namespace        string
	Name             string
	SubtypeNamespace string
	SubtypeName      string
	// SubtypeKind is the subtype's typtype, part of its identity: see
	// GetDomainDescriptors' base_kind.
	SubtypeKind string
	// Collation and Opclass are schema-qualified, or empty when the range
	// has none.
	Collation   string
	Opclass     string
	Canonical   string
	SubtypeDiff string
}

// GetRangeDescriptors resolves every range type named by oids, keyed by
// that OID (this node's own — see GetDomainDescriptors' same caveat).
func GetRangeDescriptors(ctx context.Context, db DBQuerier, oids []uint32) (map[uint32]RangeDescriptor, error) {
	result := make(map[uint32]RangeDescriptor)
	if len(oids) == 0 {
		return result, nil
	}

	sql, err := RenderSQL(SQLTemplates.GetRangeDescriptors, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to render GetRangeDescriptors SQL: %w", err)
	}

	rows, err := db.Query(ctx, sql, oids)
	if err != nil {
		return nil, fmt.Errorf("query to get range descriptors failed: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var oid uint32
		var d RangeDescriptor
		if err := rows.Scan(&oid, &d.Namespace, &d.Name, &d.SubtypeNamespace, &d.SubtypeName,
			&d.SubtypeKind, &d.Collation, &d.Opclass, &d.Canonical, &d.SubtypeDiff); err != nil {
			return nil, fmt.Errorf("failed to scan range descriptor: %w", err)
		}
		result[oid] = d
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over range descriptors: %w", err)
	}
	return result, nil
}

// CompositeAttribute is one field of a composite type (pg_type.typtype =
// 'c'), in attnum order: attribute order is part of a composite type's
// structural identity (see GetCompositeAttributes).
type CompositeAttribute struct {
	Name          string
	TypeNamespace string
	TypeName      string
	// TypeKind is the attribute type's typtype, part of its identity: see
	// GetDomainDescriptors' base_kind.
	TypeKind string
	TypeMod  int32
	// TypeText is the attribute's type as format_type prints it. Display
	// only, never compared (see BaseTypeText).
	TypeText string
	// Collation is schema-qualified, or empty when the attribute has none.
	Collation string
}

// CompositeDescriptor is one composite type's own portable identity plus
// its attributes, in declaration order.
type CompositeDescriptor struct {
	Namespace  string
	Name       string
	Attributes []CompositeAttribute
}

// GetCompositeAttributes resolves every composite type named by oids,
// keyed by that OID (this node's own), each with its attributes in
// declaration order.
func GetCompositeAttributes(ctx context.Context, db DBQuerier, oids []uint32) (map[uint32]CompositeDescriptor, error) {
	result := make(map[uint32]CompositeDescriptor)
	if len(oids) == 0 {
		return result, nil
	}

	sql, err := RenderSQL(SQLTemplates.GetCompositeAttributes, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to render GetCompositeAttributes SQL: %w", err)
	}

	rows, err := db.Query(ctx, sql, oids)
	if err != nil {
		return nil, fmt.Errorf("query to get composite attributes failed: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var oid uint32
		var namespace, name string
		var a CompositeAttribute
		if err := rows.Scan(&oid, &namespace, &name, &a.Name,
			&a.TypeNamespace, &a.TypeName, &a.TypeKind, &a.TypeMod, &a.TypeText,
			&a.Collation); err != nil {
			return nil, fmt.Errorf("failed to scan composite attribute: %w", err)
		}
		d := result[oid]
		d.Namespace, d.Name = namespace, name
		d.Attributes = append(d.Attributes, a)
		result[oid] = d
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over composite attributes: %w", err)
	}
	return result, nil
}

// EnumDescriptor is one enum type's own portable identity plus its labels,
// in enumsortorder.
type EnumDescriptor struct {
	Namespace string
	Name      string
	Labels    []string
}

// GetEnumLabels resolves every enum type named by oids, keyed by that OID
// (this node's own), each with its labels in enumsortorder — order is the
// entire point of an enum.
func GetEnumLabels(ctx context.Context, db DBQuerier, oids []uint32) (map[uint32]EnumDescriptor, error) {
	result := make(map[uint32]EnumDescriptor)
	if len(oids) == 0 {
		return result, nil
	}

	sql, err := RenderSQL(SQLTemplates.GetEnumLabels, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to render GetEnumLabels SQL: %w", err)
	}

	rows, err := db.Query(ctx, sql, oids)
	if err != nil {
		return nil, fmt.Errorf("query to get enum labels failed: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var oid uint32
		var namespace, name, label string
		if err := rows.Scan(&oid, &namespace, &name, &label); err != nil {
			return nil, fmt.Errorf("failed to scan enum label: %w", err)
		}
		d := result[oid]
		d.Namespace, d.Name = namespace, name
		d.Labels = append(d.Labels, label)
		result[oid] = d
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over enum labels: %w", err)
	}
	return result, nil
}

// TypeReference is one type's kind plus the OIDs of the types it is built
// out of. Every OID here is local to the node it was read from.
type TypeReference struct {
	OID  uint32
	Kind string // typtype: 'b' base | 'd' domain | 'e' enum | 'r' range | 'm' multirange | 'c' composite | 'p' pseudo
	// Refs holds each referenced type, with zeroes dropped: an array's
	// element type, a domain's base type, a range's subtype, a
	// multirange's range, and a composite's attribute types.
	Refs []uint32
}

// GetTypeReferences reads the kind of every type in oids and the types each
// of them refers to, for a caller resolving the full set of types a schema
// depends on. See the GetTypeReferences SQL template for which catalog
// edges are followed and why a single pass over a column's own typtype is
// not enough.
func GetTypeReferences(ctx context.Context, db DBQuerier, oids []uint32) (map[uint32]TypeReference, error) {
	result := make(map[uint32]TypeReference)
	if len(oids) == 0 {
		return result, nil
	}

	sql, err := RenderSQL(SQLTemplates.GetTypeReferences, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to render GetTypeReferences SQL: %w", err)
	}

	rows, err := db.Query(ctx, sql, oids)
	if err != nil {
		return nil, fmt.Errorf("query to get type references failed: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var (
			ref                                          TypeReference
			element, base, rangeSubtype, multirangeRange uint32
			attributes                                   []uint32
		)
		if err := rows.Scan(&ref.OID, &ref.Kind, &element, &base,
			&rangeSubtype, &multirangeRange, &attributes); err != nil {
			return nil, fmt.Errorf("failed to scan type reference: %w", err)
		}
		for _, candidate := range append([]uint32{element, base, rangeSubtype, multirangeRange}, attributes...) {
			if candidate != 0 {
				ref.Refs = append(ref.Refs, candidate)
			}
		}
		result[ref.OID] = ref
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over type references: %w", err)
	}
	return result, nil
}

// DatabaseLocale is the collation configuration of one database.
type DatabaseLocale struct {
	Name     string // datname, for a report that has to say which database
	Collate  string // datcollate
	Ctype    string // datctype
	Provider string // datlocprovider: 'c' libc | 'i' icu | 'b' builtin; empty before PostgreSQL 15
	Locale   string // datlocale, or daticulocale before PostgreSQL 17; empty when unset
}

// GetDatabaseLocale reads the connected database's collation settings.
//
// A column that does not name a collation of its own inherits these, and
// inherits them invisibly: pg_attribute records the "default" collation on
// every node whatever the database was created with. Comparing this is the
// only way to notice that two nodes holding the same rows disagree about
// how those rows sort. See the GetDatabaseLocale SQL template.
func GetDatabaseLocale(ctx context.Context, db DBQuerier) (DatabaseLocale, error) {
	var locale DatabaseLocale

	sql, err := RenderSQL(SQLTemplates.GetDatabaseLocale, nil)
	if err != nil {
		return locale, fmt.Errorf("failed to render GetDatabaseLocale SQL: %w", err)
	}

	row := db.QueryRow(ctx, sql)
	if err := row.Scan(&locale.Name, &locale.Collate, &locale.Ctype,
		&locale.Provider, &locale.Locale); err != nil {
		return locale, fmt.Errorf("failed to scan database locale: %w", err)
	}
	return locale, nil
}

// QuoteIdentifiers renders every distinct name in names the way this node's
// own PostgreSQL would write it back via quote_ident(), so identifiers
// round-trip unambiguously.
//
// The returned map has one entry per distinct input name. A name that does
// not come back is absent; callers should treat that as "print the raw
// name" for display.
func QuoteIdentifiers(ctx context.Context, db DBQuerier, names []string) (map[string]string, error) {
	result := make(map[string]string, len(names))
	if len(names) == 0 {
		return result, nil
	}

	sql, err := RenderSQL(SQLTemplates.QuoteIdentifiers, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to render QuoteIdentifiers SQL: %w", err)
	}

	rows, err := db.Query(ctx, sql, names)
	if err != nil {
		return nil, fmt.Errorf("query to quote identifiers failed: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var raw, quoted string
		if err := rows.Scan(&raw, &quoted); err != nil {
			return nil, fmt.Errorf("failed to scan quoted identifier: %w", err)
		}
		result[raw] = quoted
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over quoted identifiers: %w", err)
	}
	return result, nil
}

// UpdateMetadata writes the metadata row of a tree that was just built and
// marks it as valid. The hash version and the basis encoding name the way
// its leaves are hashed; a tree whose row names others is computed again.
// shape is the table shape the leaves were hashed for, and validFromLSN is
// the WAL position from which CDC changes apply to the tree.
func UpdateMetadata(ctx context.Context, db DBQuerier, schema, table string, totalRows int64, blockSize, numBlocks int, isComposite bool, hashVersion int, hashEncoding string, shape TableShape, validFromLSN string) error {
	sql, err := RenderSQL(SQLTemplates.UpdateMetadata, nil)
	if err != nil {
		return fmt.Errorf("failed to render UpdateMetadata SQL: %w", err)
	}
	shapeJSON, err := json.Marshal(shape)
	if err != nil {
		return fmt.Errorf("failed to encode the table shape of '%s.%s': %w", schema, table, err)
	}

	_, err = db.Exec(ctx, sql, schema, table, totalRows, blockSize, numBlocks, isComposite, hashVersion, hashEncoding, string(shapeJSON), validFromLSN)
	if err != nil {
		return fmt.Errorf("query to update metadata for '%s.%s' failed: %w", schema, table, err)
	}

	return nil
}

func UpdateLeafHashes(ctx context.Context, db DBQuerier, mtreeTable string, leafHash []byte, nodePosition int64) (int64, error) {
	data := map[string]interface{}{
		"MtreeTable": mtreeTable,
	}

	sql, err := RenderSQL(SQLTemplates.UpdateLeafHashes, data)
	if err != nil {
		return 0, fmt.Errorf("failed to render UpdateLeafHashes SQL: %w", err)
	}

	var updatedNodePosition int64
	err = db.QueryRow(ctx, sql, leafHash, nodePosition).Scan(&updatedNodePosition)
	if err != nil {
		return 0, fmt.Errorf("query to update leaf hashes for '%s' failed: %w", mtreeTable, err)
	}

	return updatedNodePosition, nil
}

func UpdateLeafHashesBatch(ctx context.Context, db DBQuerier, mtreeTable string, leafHashes map[int64][]byte) error {
	tx, ok := db.(pgx.Tx)
	if !ok {
		return fmt.Errorf("UpdateLeafHashesBatch expects a pgx.Tx transaction object")
	}

	batch := &pgx.Batch{}
	updateQuery, err := RenderSQL(SQLTemplates.UpdateLeafHashesBatch, map[string]interface{}{"MtreeTable": mtreeTable})
	if err != nil {
		return fmt.Errorf("failed to render UpdateLeafHashesBatch SQL: %w", err)
	}

	for blockID, hash := range leafHashes {
		batch.Queue(updateQuery, hash, blockID)
	}

	br := tx.SendBatch(ctx, batch)
	defer br.Close()

	for i := 0; i < len(leafHashes); i++ {
		_, err := br.Exec()
		if err != nil {
			return fmt.Errorf("failed to execute update in batch: %w", err)
		}
	}

	return nil
}

// MarkLeavesDirtyByPositions flags the given leaf blocks for rehash. Used to
// refresh leaves whose stored hash is stale relative to the live table data
// (e.g. mismatches resolved as false positives during a diff).
func MarkLeavesDirtyByPositions(ctx context.Context, db DBQuerier, mtreeTable string, nodePositions []int64) error {
	data := map[string]interface{}{
		"MtreeTable": mtreeTable,
	}

	sql, err := RenderSQL(SQLTemplates.MarkLeavesDirtyByPositions, data)
	if err != nil {
		return fmt.Errorf("failed to render MarkLeavesDirtyByPositions SQL: %w", err)
	}

	_, err = db.Exec(ctx, sql, nodePositions)
	if err != nil {
		return fmt.Errorf("query to mark leaves dirty for '%s' failed: %w", mtreeTable, err)
	}

	return nil
}

func ClearDirtyFlags(ctx context.Context, db DBQuerier, mtreeTable string, nodePositions []int64) error {
	data := map[string]interface{}{
		"MtreeTable": mtreeTable,
	}

	sql, err := RenderSQL(SQLTemplates.ClearDirtyFlags, data)
	if err != nil {
		return fmt.Errorf("failed to render ClearDirtyFlags SQL: %w", err)
	}

	_, err = db.Exec(ctx, sql, nodePositions)
	if err != nil {
		return fmt.Errorf("query to clear dirty flags for '%s' failed: %w", mtreeTable, err)
	}

	return nil
}

func BuildParentNodes(ctx context.Context, db DBQuerier, mtreeTable string, nodeLevel int) (int, error) {
	data := map[string]interface{}{
		"MtreeTable": mtreeTable,
	}

	sql, err := RenderSQL(SQLTemplates.BuildParentNodes, data)
	if err != nil {
		return 0, fmt.Errorf("failed to render BuildParentNodes SQL: %w", err)
	}

	var count int
	err = db.QueryRow(ctx, sql, nodeLevel).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("query to build parent nodes for '%s' failed: %w", mtreeTable, err)
	}

	return count, nil
}

func GetRootNode(ctx context.Context, db DBQuerier, mtreeTable string) (*types.RootNode, error) {
	data := map[string]interface{}{
		"MtreeTable": mtreeTable,
	}

	sql, err := RenderSQL(SQLTemplates.GetRootNode, data)
	if err != nil {
		return nil, fmt.Errorf("failed to render GetRootNode SQL: %w", err)
	}

	var rootNode types.RootNode
	err = db.QueryRow(ctx, sql).Scan(&rootNode.NodePosition, &rootNode.NodeHash)
	if err != nil {
		return nil, fmt.Errorf("query to get root node for '%s' failed: %w", mtreeTable, err)
	}

	return &rootNode, nil
}

func GetNodeChildren(ctx context.Context, db DBQuerier, mtreeTable string, nodeLevel, nodePosition int) ([]types.NodeChild, error) {
	data := map[string]interface{}{
		"MtreeTable": mtreeTable,
	}

	sql, err := RenderSQL(SQLTemplates.GetNodeChildren, data)
	if err != nil {
		return nil, fmt.Errorf("failed to render GetNodeChildren SQL: %w", err)
	}

	rows, err := db.Query(ctx, sql, nodeLevel, nodePosition)
	if err != nil {
		return nil, fmt.Errorf("query to get node children for '%s' failed: %w", mtreeTable, err)
	}
	defer rows.Close()

	var children []types.NodeChild
	for rows.Next() {
		var child types.NodeChild
		if err := rows.Scan(&child.NodeLevel, &child.NodePosition, &child.NodeHash); err != nil {
			return nil, fmt.Errorf("failed to scan node child: %w", err)
		}
		children = append(children, child)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over node children: %w", err)
	}

	return children, nil
}

// GetLeafRanges returns the bounds of the leaves at nodePositions, in the
// order of their positions. A bound holds the text of every key column, the
// output of its type: the query asks for the bounds in the text format, so
// the client does not convert them. The first leaf has no lower bound, and a
// NULL range_end is no upper bound.
func GetLeafRanges(ctx context.Context, db DBQuerier, mtreeTable string, nodePositions []int64, simplePrimaryKey bool, key []string) ([]types.LeafRange, error) {
	tmpl := SQLTemplates.GetLeafRanges
	data := map[string]any{"MtreeTable": mtreeTable}
	if !simplePrimaryKey {
		startAttrs := make([]string, len(key))
		endAttrs := make([]string, len(key))
		for i, k := range key {
			attr := pgx.Identifier{k}.Sanitize()
			startAttrs[i] = fmt.Sprintf("(range_start).%s", attr)
			endAttrs[i] = fmt.Sprintf("(range_end).%s", attr)
		}
		tmpl = SQLTemplates.GetLeafRangesExpanded
		data["StartAttrs"] = strings.Join(startAttrs, ", ")
		data["EndAttrs"] = strings.Join(endAttrs, ", ")
	}
	sql, err := RenderSQL(tmpl, data)
	if err != nil {
		return nil, fmt.Errorf("failed to render GetLeafRanges SQL: %w", err)
	}

	n := len(key)
	rows, err := db.Query(ctx, sql, pgx.QueryResultFormats{pgx.TextFormatCode}, nodePositions) // nosemgrep
	if err != nil {
		return nil, fmt.Errorf("query to get leaf ranges for '%s' failed: %w", mtreeTable, err)
	}
	defer rows.Close()

	var ranges []types.LeafRange
	for rows.Next() {
		raw := rows.RawValues()
		if len(raw) != 1+2*n {
			return nil, fmt.Errorf("leaf ranges of '%s': expected %d columns, got %d", mtreeTable, 1+2*n, len(raw))
		}
		pos, err := strconv.ParseInt(string(raw[0]), 10, 64)
		if err != nil {
			return nil, fmt.Errorf("leaf ranges of '%s': node position: %w", mtreeTable, err)
		}
		ranges = append(ranges, types.LeafRange{
			RangeStart: OpenFirstBlockStart(pos, textBound(raw[1:1+n])),
			RangeEnd:   textBound(raw[1+n:]),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating over leaf ranges: %w", err)
	}
	return ranges, nil
}

func GetRowCountEstimateFromMetadata(ctx context.Context, db DBQuerier, schema, table string) (int64, error) {
	sql, err := RenderSQL(SQLTemplates.GetRowCountEstimate, nil)
	if err != nil {
		return 0, fmt.Errorf("failed to render GetRowCountEstimate SQL: %w", err)
	}

	var count int64
	err = db.QueryRow(ctx, sql, schema, table).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("query to get row count estimate from metadata for '%s.%s' failed: %w", schema, table, err)
	}

	return count, nil
}

func GetMaxNodePosition(ctx context.Context, db DBQuerier, mtreeTable string) (int64, error) {
	data := map[string]interface{}{
		"MtreeTable": mtreeTable,
	}
	sql, err := RenderSQL(SQLTemplates.GetMaxNodePosition, data)
	if err != nil {
		return 0, fmt.Errorf("failed to render GetMaxNodePosition SQL: %w", err)
	}
	var pos int64
	if err := db.QueryRow(ctx, sql).Scan(&pos); err != nil {
		return 0, fmt.Errorf("query to get max node position for '%s' failed: %w", mtreeTable, err)
	}
	return pos, nil
}

func GetBlockSizeFromMetadata(ctx context.Context, db DBQuerier, schema, table string) (int, error) {
	data := map[string]interface{}{}
	query, err := RenderSQL(SQLTemplates.GetBlockSizeFromMetadata, data)
	if err != nil {
		return 0, fmt.Errorf("failed to render GetBlockSizeFromMetadata SQL: %w", err)
	}
	var blockSize int
	err = db.QueryRow(ctx, query, schema, table).Scan(&blockSize)
	if err != nil {
		return 0, fmt.Errorf("query to get block size from metadata for '%s.%s' failed: %w", schema, table, err)
	}
	return blockSize, nil
}

// ErrMetadataOfEarlierRelease means that the metadata table of the Merkle
// trees on a node was made by an earlier release of ACE. ACE does not
// upgrade it.
var ErrMetadataOfEarlierRelease = errors.New("the Merkle tree metadata table was made by an earlier release of ACE, " +
	"and this ACE does not upgrade it; run 'mtree teardown' and 'mtree init', then 'mtree build' for each table")

// CheckMetadataTable returns ErrMetadataOfEarlierRelease if the metadata
// table of the Merkle trees lacks the columns of this ACE. It only reads the
// catalog. If the table or its schema does not exist, the error of the
// server (42P01 or 3F000) is returned wrapped.
func CheckMetadataTable(ctx context.Context, db DBQuerier) error {
	sql, err := RenderSQL(SQLTemplates.MetadataTableCurrent, nil)
	if err != nil {
		return fmt.Errorf("failed to render MetadataTableCurrent SQL: %w", err)
	}
	table := pgx.Identifier{config.Get().MTree.Schema, "ace_mtree_metadata"}.Sanitize()
	var current bool
	if err := db.QueryRow(ctx, sql, table).Scan(&current); err != nil {
		return fmt.Errorf("query to check the columns of the metadata table failed: %w", err)
	}
	if !current {
		return ErrMetadataOfEarlierRelease
	}
	return nil
}

// GetHashVersion returns the hash version of the tree of schema.table. If
// the metadata table has no row for it, the error wraps pgx.ErrNoRows.
func GetHashVersion(ctx context.Context, db DBQuerier, schema, table string) (int, error) {
	sql, err := RenderSQL(SQLTemplates.GetHashVersion, nil)
	if err != nil {
		return 0, fmt.Errorf("failed to render GetHashVersion SQL: %w", err)
	}

	var version int
	err = db.QueryRow(ctx, sql, schema, table).Scan(&version)
	if err != nil {
		return 0, fmt.Errorf("query to get hash version for '%s.%s' failed: %w", schema, table, err)
	}
	return version, nil
}

// MarkAllLeavesDirtySQL returns the statement that marks all leaves of
// mtreeTable dirty.
func MarkAllLeavesDirtySQL(mtreeTable string) (string, error) {
	sql, err := RenderSQL(SQLTemplates.MarkAllLeavesDirty, map[string]any{
		"MtreeTable": mtreeTable,
	})
	if err != nil {
		return "", fmt.Errorf("failed to render MarkAllLeavesDirty SQL: %w", err)
	}
	return sql, nil
}

func MarkAllLeavesDirty(ctx context.Context, db DBQuerier, mtreeTable string) (int64, error) {
	sql, err := MarkAllLeavesDirtySQL(mtreeTable)
	if err != nil {
		return 0, err
	}

	tag, err := db.Exec(ctx, sql)
	if err != nil {
		return 0, fmt.Errorf("query to mark all leaves dirty for '%s' failed: %w", mtreeTable, err)
	}
	return tag.RowsAffected(), nil
}

// GetHashEncoding returns the basis encoding of the leaf hashes of the tree
// of schema.table, or "" if the tree does not name one.
func GetHashEncoding(ctx context.Context, db DBQuerier, schema, table string) (string, error) {
	sql, err := RenderSQL(SQLTemplates.GetHashEncoding, nil)
	if err != nil {
		return "", fmt.Errorf("failed to render GetHashEncoding SQL: %w", err)
	}
	var enc string
	if err := db.QueryRow(ctx, sql, schema, table).Scan(&enc); err != nil {
		return "", fmt.Errorf("query to get hash encoding for '%s.%s' failed: %w", schema, table, err)
	}
	return enc, nil
}

// UpdateHashVersion sets the hash version and the basis encoding of the leaf
// hashes of the tree of schema.table.
func UpdateHashVersion(ctx context.Context, db DBQuerier, schema, table string, version int, encoding string) error {
	sql, err := RenderSQL(SQLTemplates.UpdateHashVersion, nil)
	if err != nil {
		return fmt.Errorf("failed to render UpdateHashVersion SQL: %w", err)
	}

	_, err = db.Exec(ctx, sql, version, schema, table, encoding)
	if err != nil {
		return fmt.Errorf("query to update hash version for '%s.%s' failed: %w", schema, table, err)
	}
	return nil
}

func GetMaxNodeLevel(ctx context.Context, db DBQuerier, mtreeTable string) (int, error) {
	data := map[string]interface{}{
		"MtreeTable": mtreeTable,
	}

	sql, err := RenderSQL(SQLTemplates.GetMaxNodeLevel, data)
	if err != nil {
		return 0, fmt.Errorf("failed to render GetMaxNodeLevel SQL: %w", err)
	}

	var maxLevel int
	err = db.QueryRow(ctx, sql).Scan(&maxLevel)
	if err != nil {
		return 0, fmt.Errorf("query to get max node level for '%s' failed: %w", mtreeTable, err)
	}

	return maxLevel, nil
}

// AceSchemaComment is the comment that mtree init puts on the schema of
// ACE when it creates it. ACE uses, and drops, only a schema with this
// comment. It must not hold a quote character.
const AceSchemaComment = "Schema of pgEdge ACE, created by mtree init. mtree teardown drops it with CASCADE."

// GetAceSchemaComment returns whether the schema of ACE named schema exists
// and its comment, "" if it has none.
func GetAceSchemaComment(ctx context.Context, db DBQuerier, schema string) (exists bool, comment string, err error) {
	sql, err := RenderSQL(SQLTemplates.GetAceSchemaComment, nil)
	if err != nil {
		return false, "", fmt.Errorf("failed to render GetAceSchemaComment SQL: %w", err)
	}
	var c *string
	err = db.QueryRow(ctx, sql, schema).Scan(&c)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, "", nil
	}
	if err != nil {
		return false, "", fmt.Errorf("query to read the schema of ACE failed: %w", err)
	}
	if c != nil {
		comment = *c
	}
	return true, comment, nil
}

// CreateAceSchema creates the schema of ACE named schema with
// AceSchemaComment and takes all privileges on it from PUBLIC and from every
// role other than the owner. Default privileges of the owner can give such a
// role privileges on a new schema. Run it in a transaction.
func CreateAceSchema(ctx context.Context, db DBQuerier, schema string) error {
	ident := pgx.Identifier{schema}.Sanitize()
	sql, err := RenderSQL(SQLTemplates.CreateAceSchema, map[string]any{"Schema": ident})
	if err != nil {
		return fmt.Errorf("failed to render CreateAceSchema SQL: %w", err)
	}
	if _, err := db.Exec(ctx, sql); err != nil {
		return fmt.Errorf("query to create the schema of ACE failed: %w", err)
	}
	roles, err := listAceSchemaGrantees(ctx, db, schema)
	if err != nil {
		return err
	}
	for _, role := range roles {
		sql, err := RenderSQL(SQLTemplates.RevokeAceSchema, map[string]any{"Schema": ident, "Role": pgx.Identifier{role}.Sanitize()})
		if err != nil {
			return fmt.Errorf("failed to render RevokeAceSchema SQL: %w", err)
		}
		if _, err := db.Exec(ctx, sql); err != nil {
			return fmt.Errorf("query to revoke privileges of role %s on the schema of ACE failed: %w", role, err)
		}
	}
	return nil
}

// listAceSchemaGrantees returns the roles other than the owner that have a
// privilege on the schema of ACE named schema.
func listAceSchemaGrantees(ctx context.Context, db DBQuerier, schema string) ([]string, error) {
	sql, err := RenderSQL(SQLTemplates.ListAceSchemaGrantees, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to render ListAceSchemaGrantees SQL: %w", err)
	}
	rows, err := db.Query(ctx, sql, schema)
	if err != nil {
		return nil, fmt.Errorf("query to list the roles with privileges on the schema of ACE failed: %w", err)
	}
	roles, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("failed to list the roles with privileges on the schema of ACE: %w", err)
	}
	return roles, nil
}

// CDCNames are a publication and a replication slot that mtree init
// created.
type CDCNames struct {
	Publication, Slot string
}

// ListCDCNames returns the publications and slots recorded in the CDC
// metadata table of the schema of ACE named schema, or nil if there is no
// such table.
func ListCDCNames(ctx context.Context, db DBQuerier, schema string) ([]CDCNames, error) {
	var exists bool
	table := pgx.Identifier{schema, "ace_cdc_metadata"}.Sanitize()
	if err := db.QueryRow(ctx, "SELECT pg_catalog.to_regclass($1) IS NOT NULL", table).Scan(&exists); err != nil {
		return nil, fmt.Errorf("query to find the CDC metadata table failed: %w", err)
	}
	if !exists {
		return nil, nil
	}
	sql, err := RenderSQL(SQLTemplates.ListCDCNames, map[string]any{"Schema": pgx.Identifier{schema}.Sanitize()})
	if err != nil {
		return nil, fmt.Errorf("failed to render ListCDCNames SQL: %w", err)
	}
	rows, err := db.Query(ctx, sql)
	if err != nil {
		return nil, fmt.Errorf("query to list the publications and slots of ACE failed: %w", err)
	}
	names, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (CDCNames, error) {
		var n CDCNames
		err := row.Scan(&n.Publication, &n.Slot)
		return n, err
	})
	if err != nil {
		return nil, fmt.Errorf("failed to list the publications and slots of ACE: %w", err)
	}
	return names, nil
}

// DropAceSchema drops the schema of ACE named schema with CASCADE: every
// object in it, and every object that depends on one of them. The caller
// passes the name that it checked for the comment of ACE, not a name read
// from the configuration again.
func DropAceSchema(ctx context.Context, db DBQuerier, schema string) error {
	sql, err := RenderSQL(SQLTemplates.DropAceSchema, map[string]any{"Schema": pgx.Identifier{schema}.Sanitize()})
	if err != nil {
		return fmt.Errorf("failed to render DropAceSchema SQL: %w", err)
	}
	if _, err := db.Exec(ctx, sql); err != nil {
		return fmt.Errorf("query to drop the schema of the Merkle trees failed: %w", err)
	}
	return nil
}

func DropMetadataTable(ctx context.Context, db DBQuerier) error {
	sql, err := RenderSQL(SQLTemplates.DropMetadataTable, nil)
	if err != nil {
		return fmt.Errorf("failed to render DropMetadataTable SQL: %w", err)
	}

	_, err = db.Exec(ctx, sql)
	if err != nil {
		return fmt.Errorf("query to drop metadata table failed: %w", err)
	}

	return nil
}

func DropMtreeTable(ctx context.Context, db DBQuerier, mtreeTable string) error {
	data := map[string]interface{}{
		"MtreeTable": mtreeTable,
	}

	sql, err := RenderSQL(SQLTemplates.DropMtreeTable, data)
	if err != nil {
		return fmt.Errorf("failed to render DropMtreeTable SQL: %w", err)
	}

	_, err = db.Exec(ctx, sql)
	if err != nil {
		return fmt.Errorf("query to drop mtree table for '%s' failed: %w", mtreeTable, err)
	}

	return nil
}

func DeleteParentNodes(ctx context.Context, db DBQuerier, mtreeTable string) error {
	data := map[string]interface{}{
		"MtreeTable": mtreeTable,
	}

	sql, err := RenderSQL(SQLTemplates.DeleteParentNodes, data)
	if err != nil {
		return fmt.Errorf("failed to render DeleteParentNodes SQL: %w", err)
	}

	_, err = db.Exec(ctx, sql)
	if err != nil {
		return fmt.Errorf("query to delete parent nodes for '%s' failed: %w", mtreeTable, err)
	}

	return nil
}

func UpdateNodePosition(ctx context.Context, db DBQuerier, mtreeTable string, oldPosition, newPosition int64) error {
	data := map[string]interface{}{
		"MtreeTable": mtreeTable,
	}
	query, err := RenderSQL(SQLTemplates.UpdateNodePosition, data)
	if err != nil {
		return fmt.Errorf("failed to render UpdateNodePosition SQL: %w", err)
	}
	_, err = db.Exec(ctx, query, newPosition, oldPosition)
	return err
}

func DeleteBlock(ctx context.Context, db DBQuerier, mtreeTable string, position int64) error {
	data := map[string]interface{}{
		"MtreeTable": mtreeTable,
	}
	query, err := RenderSQL(SQLTemplates.DeleteBlock, data)
	if err != nil {
		return fmt.Errorf("failed to render DeleteBlock SQL: %w", err)
	}
	_, err = db.Exec(ctx, query, position)
	return err
}

func UpdateNodePositionsSequential(ctx context.Context, db DBQuerier, mtreeTable string, startPosition int64) error {
	data := map[string]interface{}{
		"MtreeTable": mtreeTable,
	}
	query, err := RenderSQL(SQLTemplates.UpdateNodePositionsSequential, data)
	if err != nil {
		return fmt.Errorf("failed to render UpdateNodePositionsSequential SQL: %w", err)
	}
	_, err = db.Exec(ctx, query, startPosition, startPosition)
	return err
}

func CreatePublication(ctx context.Context, db DBQuerier, publicationName string) error {
	data := map[string]interface{}{
		"PublicationName": publicationName,
	}
	sql, err := RenderSQL(SQLTemplates.CreatePublication, data)
	if err != nil {
		return fmt.Errorf("failed to render CreatePublication SQL: %w", err)
	}

	_, err = db.Exec(ctx, sql)
	if err != nil {
		return fmt.Errorf("query to create publication failed: %w", err)
	}

	return nil
}

func CreateReplicationSlot(ctx context.Context, db DBQuerier, slotName string) error {
	data := map[string]interface{}{
		"SlotName": slotName,
	}
	sql, err := RenderSQL(SQLTemplates.CreateReplicationSlot, data)
	if err != nil {
		return fmt.Errorf("failed to render CreateReplicationSlot SQL: %w", err)
	}

	_, err = db.Exec(ctx, sql)
	if err != nil {
		return fmt.Errorf("query to create replication slot failed: %w", err)
	}

	return nil
}

func UpdateCDCMetadata(ctx context.Context, db DBQuerier, publicationName, slotName, startLSN string, tables []string) error {
	sql, err := RenderSQL(SQLTemplates.UpdateCDCMetadata, nil)
	if err != nil {
		return fmt.Errorf("failed to render UpdateCDCMetadata SQL: %w", err)
	}

	_, err = db.Exec(ctx, sql, publicationName, slotName, startLSN, tables)
	if err != nil {
		return fmt.Errorf("query to update cdc metadata failed: %w", err)
	}

	return nil
}

func AlterPublicationAddTable(ctx context.Context, db DBQuerier, publicationName, tableName string) error {
	data := map[string]interface{}{
		"PublicationName": publicationName,
		"TableName":       tableName,
	}
	sql, err := RenderSQL(SQLTemplates.AlterPublicationAddTable, data)
	if err != nil {
		return fmt.Errorf("failed to render AlterPublicationAddTable SQL: %w", err)
	}

	_, err = db.Exec(ctx, sql)
	if err != nil {
		return fmt.Errorf("query to alter publication failed: %w", err)
	}

	return nil
}

// AnalyzeTable runs ANALYZE on schema.table.
func AnalyzeTable(ctx context.Context, db DBQuerier, schema, table string) error {
	data := map[string]interface{}{
		"TableName": pgx.Identifier{schema, table}.Sanitize(),
	}
	sql, err := RenderSQL(SQLTemplates.AnalyzeTable, data)
	if err != nil {
		return fmt.Errorf("failed to render AnalyzeTable SQL: %w", err)
	}

	if _, err := db.Exec(ctx, sql); err != nil {
		return fmt.Errorf("ANALYZE of %s.%s failed: %w", schema, table, err)
	}

	return nil
}

// CanAnalyzeTable reports whether the current role may run ANALYZE on
// schema.table. ANALYZE itself does not fail for a role that may not
// analyze the table: the server writes a WARNING and skips the table.
func CanAnalyzeTable(ctx context.Context, db DBQuerier, schema, table string) (bool, error) {
	sql, err := RenderSQL(SQLTemplates.CanAnalyzeTable, nil)
	if err != nil {
		return false, fmt.Errorf("failed to render CanAnalyzeTable SQL: %w", err)
	}

	var ok bool
	if err := db.QueryRow(ctx, sql, schema, table).Scan(&ok); err != nil {
		return false, fmt.Errorf("query to check the ANALYZE privilege on %s.%s failed: %w", schema, table, err)
	}

	return ok, nil
}

func DropPublication(ctx context.Context, db DBQuerier, publicationName string) error {
	data := map[string]interface{}{
		"PublicationName": publicationName,
	}
	sql, err := RenderSQL(SQLTemplates.DropPublication, data)
	if err != nil {
		return fmt.Errorf("failed to render DropPublication SQL: %w", err)
	}

	_, err = db.Exec(ctx, sql)
	if err != nil {
		return fmt.Errorf("query to drop publication failed: %w", err)
	}

	return nil
}

// GetActiveSlotPID returns the PID of the active consumer holding the named
// logical replication slot, or nil if the slot exists but is not currently
// active (or does not exist). Used to detect a running `mtree listen` before a
// bounded CDC drain attempts to attach to the same slot.
func GetActiveSlotPID(ctx context.Context, db DBQuerier, slotName string) (*int32, error) {
	var pid *int32
	pidSQL, err := RenderSQL(SQLTemplates.GetReplicationSlotPID, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to render GetReplicationSlotPID SQL: %w", err)
	}

	err = db.QueryRow(ctx, pidSQL, slotName).Scan(&pid)
	if err != nil && err != pgx.ErrNoRows {
		return nil, fmt.Errorf("query to get replication slot PID failed for slot %s: %w", slotName, err)
	}
	return pid, nil
}

// GetSystemIdentifier returns the system identifier of the server of db.
// The value is the unsigned number that pg_controldata shows.
func GetSystemIdentifier(ctx context.Context, db DBQuerier) (uint64, error) {
	var id int64
	if err := db.QueryRow(ctx, `SELECT system_identifier FROM pg_control_system()`).Scan(&id); err != nil {
		return 0, fmt.Errorf("failed to read the system identifier of the server: %w", err)
	}
	return uint64(id), nil
}

// ReplicationSlotExists reports whether the server of db has the
// replication slot slotName in the current database.
func ReplicationSlotExists(ctx context.Context, db DBQuerier, slotName string) (bool, error) {
	var exists bool
	if err := db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_replication_slots WHERE slot_name = $1 AND database = current_database())`, slotName).Scan(&exists); err != nil {
		return false, fmt.Errorf("failed to look up the replication slot %s: %w", slotName, err)
	}
	return exists, nil
}

func DropReplicationSlot(ctx context.Context, db DBQuerier, slotName string) error {
	pid, err := GetActiveSlotPID(ctx, db, slotName)
	if err != nil {
		return err
	}

	if pid != nil {
		terminateSQL, err := RenderSQL(SQLTemplates.TerminateBackend, nil)
		if err != nil {
			return fmt.Errorf("failed to render TerminateBackend SQL: %w", err)
		}
		_, err = db.Exec(ctx, terminateSQL, *pid)
		if err != nil {
			return fmt.Errorf("failed to terminate backend (pid: %d) for replication slot %s: %w", *pid, slotName, err)
		}

		checkPidSQL, err := RenderSQL(SQLTemplates.CheckPIDExists, nil)
		if err != nil {
			return fmt.Errorf("failed to render CheckPIDExists SQL: %w", err)
		}

		for i := 0; i < 20; i++ {
			var checkPid int32
			err := db.QueryRow(ctx, checkPidSQL, *pid).Scan(&checkPid)
			if err == pgx.ErrNoRows {
				pid = nil // PID is gone.
				break
			}
			if err != nil {
				return fmt.Errorf("failed to check for PID %d: %w", *pid, err)
			}
			time.Sleep(100 * time.Millisecond)
		}

		if pid != nil {
			return fmt.Errorf("timed out waiting for backend (pid: %d) to terminate", *pid)
		}
	}

	sql, err := RenderSQL(SQLTemplates.DropReplicationSlot, nil)
	if err != nil {
		return fmt.Errorf("failed to render DropReplicationSlot SQL: %w", err)
	}

	_, err = db.Exec(ctx, sql, slotName)
	if err != nil {
		return fmt.Errorf("query to drop replication slot failed: %w", err)
	}

	return nil
}

func DropCDCMetadataTable(ctx context.Context, db DBQuerier) error {
	sql, err := RenderSQL(SQLTemplates.DropCDCMetadataTable, nil)
	if err != nil {
		return fmt.Errorf("failed to render DropCDCMetadataTable SQL: %w", err)
	}

	_, err = db.Exec(ctx, sql)
	if err != nil {
		return fmt.Errorf("query to drop cdc metadata table failed: %w", err)
	}

	return nil
}

// GetCDCMetadata reads cdc metadata for a publication. pubCommitLSN is
// empty for legacy rows that pre-date that column; callers must treat
// empty as uncheckable and skip the publication-commit guard with a
// warning.
func GetCDCMetadata(ctx context.Context, db DBQuerier, publicationName string) (slotName, startLSN string, tables []string, pubCommitLSN string, err error) {
	sql, err := RenderSQL(SQLTemplates.GetCDCMetadata, nil)
	if err != nil {
		return "", "", nil, "", err
	}
	err = db.QueryRow(ctx, sql, publicationName).Scan(&slotName, &startLSN, &tables, &pubCommitLSN)
	if err != nil {
		return "", "", nil, "", err
	}
	return slotName, startLSN, tables, pubCommitLSN, nil
}

// InitCDCMetadata sets cdc metadata at init time, including pub_commit_lsn.
// Ongoing flushes use UpdateCDCMetadata, which leaves pub_commit_lsn
// untouched so it always reflects the LSN captured at init.
func InitCDCMetadata(ctx context.Context, db DBQuerier, publicationName, slotName, startLSN, pubCommitLSN string, tables []string) error {
	sql, err := RenderSQL(SQLTemplates.InitCDCMetadata, nil)
	if err != nil {
		return fmt.Errorf("failed to render InitCDCMetadata SQL: %w", err)
	}
	if tables == nil {
		tables = []string{}
	}
	_, err = db.Exec(ctx, sql, publicationName, slotName, startLSN, pubCommitLSN, tables)
	if err != nil {
		return fmt.Errorf("query to init cdc metadata failed: %w", err)
	}
	return nil
}

// CurrentWalInsertLSN returns the current WAL insert LSN. Called mid Phase
// A, after CREATE PUBLICATION, so the value is strictly less than Phase
// A's commit LSN; since Phase B's slot has consistent_point >= that commit
// LSN, the returned value is a safe lower bound for any valid replication
// start LSN.
func CurrentWalInsertLSN(ctx context.Context, db DBQuerier) (string, error) {
	sql, err := RenderSQL(SQLTemplates.CurrentWalInsertLSN, nil)
	if err != nil {
		return "", fmt.Errorf("failed to render CurrentWalInsertLSN SQL: %w", err)
	}
	var lsn string
	if err := db.QueryRow(ctx, sql).Scan(&lsn); err != nil {
		return "", fmt.Errorf("failed to fetch current WAL insert LSN: %w", err)
	}
	return lsn, nil
}

// Operations of an MtreeKeyChange.
const (
	MtreeOpInsert = "insert"
	MtreeOpUpdate = "update"
	MtreeOpDelete = "delete"
)

// MtreeKeyChange is a change of one row for the counters of the tree. Key
// holds the text of each key column, the output of its type, in the order of
// the primary key.
type MtreeKeyChange struct {
	Op  string
	Key []string
}

// UpdateMtreeCounters marks dirty the leaves of mtreeTable that hold the keys
// of changes and adds the inserts and deletes to the counters of the leaves.
// castTypes holds the cast type of each key column, in the order of the
// primary key. keyType is the composite key type of the tree; a simple key
// does not use it.
//
// The client does not read or build key values. The operations are one text[]
// parameter, and the texts of each key column are one more text[] parameter.
// The server casts each text to the cast type of its column and builds the
// key from the columns. So the text of the statement depends only on the
// tree and the number of key columns, and the server keeps one prepared
// statement for it, whatever the number of changes.
//
// A type with its own cast from text gets this cast, not its input function.
// For the key types of PostgreSQL both read the output of the type in the
// same way. A user type whose cast from text reads its output in another way
// gives another key.
func UpdateMtreeCounters(ctx context.Context, db DBQuerier, mtreeTable string, keyType string, castTypes []string, changes []MtreeKeyChange) error {
	sql, args, err := UpdateMtreeCountersSQL(mtreeTable, keyType, castTypes, changes)
	if err != nil || sql == "" {
		return err
	}
	// The statement has only the names of the tree, of its key type and of
	// the cast types, quoted by the caller; the operations and the key texts
	// are parameters.
	_, err = db.Exec(ctx, sql, args...) // nosemgrep
	return err
}

// UpdateMtreeCountersSQL returns the statement and the parameters of
// UpdateMtreeCounters, for a caller that sends the statement with others in
// one batch. The statement is empty when changes is empty.
func UpdateMtreeCountersSQL(mtreeTable string, keyType string, castTypes []string, changes []MtreeKeyChange) (string, []any, error) {
	n := len(castTypes)
	if n == 0 {
		return "", nil, fmt.Errorf("update counters of %s: no key columns", mtreeTable)
	}
	if n > 1 && keyType == "" {
		return "", nil, fmt.Errorf("update counters of %s: no key type for a composite key", mtreeTable)
	}
	if len(changes) == 0 {
		return "", nil, nil
	}
	args, err := counterArgs(changes, n)
	if err != nil {
		return "", nil, fmt.Errorf("update counters of %s: %w", mtreeTable, err)
	}

	keyValue, keyColumns, arrays := counterKeySQL(castTypes, keyType)
	sql, err := RenderSQL(SQLTemplates.UpdateMtreeCounters, struct {
		MtreeTable string
		KeyValue   string
		KeyColumns string
		Arrays     string
	}{
		MtreeTable: mtreeTable,
		KeyValue:   keyValue,
		KeyColumns: keyColumns,
		Arrays:     arrays,
	})
	if err != nil {
		return "", nil, err
	}
	return sql, args, nil
}

// counterKeySQL returns the parts of the counters update for a key with the
// cast types castTypes: the expression of the key of the tree, the names of
// the key columns, and the text[] parameters of the operations and of each
// key column.
func counterKeySQL(castTypes []string, keyType string) (keyValue, keyColumns, arrays string) {
	names := make([]string, len(castTypes))
	values := make([]string, len(castTypes))
	params := []string{"$1::text[]"}
	for i, typ := range castTypes {
		names[i] = fmt.Sprintf("k%d", i+1)
		values[i] = fmt.Sprintf("k.%s::%s", names[i], typ)
		params = append(params, fmt.Sprintf("$%d::text[]", i+2))
	}
	keyValue = values[0]
	if len(values) > 1 {
		keyValue = "ROW(" + strings.Join(values, ", ") + ")::" + keyType
	}
	return keyValue, strings.Join(names, ", "), strings.Join(params, ", ")
}

// counterArgs returns the parameters of the counters update for changes with
// n key columns: the operations, then the texts of each key column.
func counterArgs(changes []MtreeKeyChange, n int) ([]any, error) {
	ops := make([]string, len(changes))
	keys := make([][]string, n)
	for i := range keys {
		keys[i] = make([]string, len(changes))
	}
	for j, ch := range changes {
		switch ch.Op {
		case MtreeOpInsert, MtreeOpUpdate, MtreeOpDelete:
		default:
			return nil, fmt.Errorf("unknown operation %q", ch.Op)
		}
		if len(ch.Key) != n {
			return nil, fmt.Errorf("a key has %d values for %d key columns", len(ch.Key), n)
		}
		ops[j] = ch.Op
		for i, text := range ch.Key {
			keys[i][j] = text
		}
	}
	args := []any{ops}
	for _, k := range keys {
		args = append(args, k)
	}
	return args, nil
}

func ResetPositionsByStartFromTemp(ctx context.Context, db DBQuerier, mtreeTable string, offset int64) error {
	data := map[string]any{
		"MtreeTable": mtreeTable,
	}
	query, err := RenderSQL(SQLTemplates.ResetPositionsByStartFromTemp, data)
	if err != nil {
		return fmt.Errorf("failed to render ResetPositionsByStartFromTemp SQL: %w", err)
	}
	if _, err := db.Exec(ctx, query, offset); err != nil {
		return fmt.Errorf("query to reset positions from temp failed: %w", err)
	}
	return nil
}

func UpdateAllLeafNodePositionsToTemp(ctx context.Context, db DBQuerier, mtreeTable string, offset int64) error {
	data := map[string]any{
		"MtreeTable": mtreeTable,
	}
	sql, err := RenderSQL(SQLTemplates.UpdateAllLeafNodePositionsToTemp, data)
	if err != nil {
		return fmt.Errorf("failed to render UpdateAllLeafNodePositionsToTemp SQL: %w", err)
	}
	if _, err := db.Exec(ctx, sql, offset); err != nil {
		return fmt.Errorf("query to update all leaf node positions to temp failed: %w", err)
	}
	return nil
}

func AlterPublicationDropTable(ctx context.Context, db DBQuerier, publicationName, tableName string) error {
	data := map[string]interface{}{
		"PublicationName": publicationName,
		"TableName":       tableName,
	}
	sql, err := RenderSQL(SQLTemplates.AlterPublicationDropTable, data)
	if err != nil {
		return fmt.Errorf("failed to render AlterPublicationDropTable SQL: %w", err)
	}

	_, err = db.Exec(ctx, sql)
	if err != nil {
		return fmt.Errorf("query to alter publication failed: %w", err)
	}

	return nil
}

// GetPublicationRelations returns the relations named in the publication, or
// exists = false if there is no such publication.
func GetPublicationRelations(ctx context.Context, db DBQuerier, publicationName string) (exists bool, rels []RelationInfo, err error) {
	existsSQL, err := RenderSQL(SQLTemplates.PublicationExists, nil)
	if err != nil {
		return false, nil, fmt.Errorf("failed to render PublicationExists SQL: %w", err)
	}
	if err := db.QueryRow(ctx, existsSQL, publicationName).Scan(&exists); err != nil {
		return false, nil, fmt.Errorf("query to check publication %s failed: %w", publicationName, err)
	}
	if !exists {
		return false, nil, nil
	}

	sql, err := RenderSQL(SQLTemplates.GetPublicationRelations, nil)
	if err != nil {
		return false, nil, fmt.Errorf("failed to render GetPublicationRelations SQL: %w", err)
	}
	rows, err := db.Query(ctx, sql, publicationName)
	if err != nil {
		return false, nil, fmt.Errorf("query to list the tables of publication %s failed: %w", publicationName, err)
	}
	defer rows.Close()
	for rows.Next() {
		var r RelationInfo
		if err := rows.Scan(&r.Schema, &r.Name); err != nil {
			return false, nil, fmt.Errorf("failed to scan publication relation row: %w", err)
		}
		rels = append(rels, r)
	}
	if err := rows.Err(); err != nil {
		return false, nil, fmt.Errorf("error iterating publication relation rows: %w", err)
	}
	return true, rels, nil
}

func DeleteMetadata(ctx context.Context, db DBQuerier, schema, table string) error {
	sql, err := RenderSQL(SQLTemplates.DeleteMetadata, nil)
	if err != nil {
		return fmt.Errorf("failed to render DeleteMetadata SQL: %w", err)
	}
	_, err = db.Exec(ctx, sql, schema, table)
	if err != nil {
		return fmt.Errorf("query to delete metadata for '%s.%s' failed: %w", schema, table, err)
	}
	return nil
}

func RemoveTableFromCDCMetadata(ctx context.Context, db DBQuerier, tableName, publicationName string) error {
	sql, err := RenderSQL(SQLTemplates.RemoveTableFromCDCMetadata, nil)
	if err != nil {
		return fmt.Errorf("failed to render RemoveTableFromCDCMetadata SQL: %w", err)
	}

	_, err = db.Exec(ctx, sql, tableName, publicationName)
	if err != nil {
		return fmt.Errorf("query to remove table '%s' from cdc metadata for publication '%s' failed: %w", tableName, publicationName, err)
	}

	return nil
}

func GetReplicationOriginByName(ctx context.Context, db DBQuerier, originName string) (*uint32, error) {
	sql, err := RenderSQL(SQLTemplates.GetReplicationOriginByName, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to render GetReplicationOriginByName SQL: %w", err)
	}

	var originID uint32
	err = db.QueryRow(ctx, sql, originName).Scan(&originID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("query to get replication origin by name '%s' failed: %w", originName, err)
	}

	return &originID, nil
}

func CreateReplicationOrigin(ctx context.Context, db DBQuerier, originName string) (uint32, error) {
	sql, err := RenderSQL(SQLTemplates.CreateReplicationOrigin, nil)
	if err != nil {
		return 0, fmt.Errorf("failed to render CreateReplicationOrigin SQL: %w", err)
	}

	var originID uint32
	err = db.QueryRow(ctx, sql, originName).Scan(&originID)
	if err != nil {
		return 0, fmt.Errorf("query to create replication origin '%s' failed: %w", originName, err)
	}

	return originID, nil
}

func SetupReplicationOriginSession(ctx context.Context, db DBQuerier, originName string) error {
	sql, err := RenderSQL(SQLTemplates.SetupReplicationOriginSession, nil)
	if err != nil {
		return fmt.Errorf("failed to render SetupReplicationOriginSession SQL: %w", err)
	}

	_, err = db.Exec(ctx, sql, originName)
	if err != nil {
		return fmt.Errorf("query to setup replication origin session for origin '%s' failed: %w", originName, err)
	}

	return nil
}

func ResetReplicationOriginSession(ctx context.Context, db DBQuerier) error {
	sql, err := RenderSQL(SQLTemplates.ResetReplicationOriginSession, nil)
	if err != nil {
		return fmt.Errorf("failed to render ResetReplicationOriginSession SQL: %w", err)
	}

	_, err = db.Exec(ctx, sql)
	if err != nil {
		return fmt.Errorf("query to reset replication origin session failed: %w", err)
	}

	return nil
}

func SetupReplicationOriginXact(ctx context.Context, db DBQuerier, originLSN string, originTimestamp *time.Time) error {
	if originTimestamp == nil {
		return fmt.Errorf("origin timestamp is required for pg_replication_origin_xact_setup (LSN %s)", originLSN)
	}

	sql, err := RenderSQL(SQLTemplates.SetupReplicationOriginXact, nil)
	if err != nil {
		return fmt.Errorf("failed to render SetupReplicationOriginXact SQL: %w", err)
	}

	_, err = db.Exec(ctx, sql, originLSN, *originTimestamp)
	if err != nil {
		return fmt.Errorf("query to setup replication origin xact with LSN %s failed: %w", originLSN, err)
	}

	return nil
}

func ResetReplicationOriginXact(ctx context.Context, db DBQuerier) error {
	sql, err := RenderSQL(SQLTemplates.ResetReplicationOriginXact, nil)
	if err != nil {
		return fmt.Errorf("failed to render ResetReplicationOriginXact SQL: %w", err)
	}

	_, err = db.Exec(ctx, sql)
	if err != nil {
		return fmt.Errorf("query to reset replication origin xact failed: %w", err)
	}

	return nil
}
