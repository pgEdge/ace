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
	"text/template"

	"github.com/jackc/pgx/v5"
	"github.com/pgedge/ace/pkg/config"
)

// aceTemplateFuncs provides the {{aceSchema}} function to SQL templates.
// It runs at render time, after config is loaded.
var aceTemplateFuncs = template.FuncMap{
	"aceSchema": func() string { return pgx.Identifier{config.Get().MTree.Schema}.Sanitize() },
	// A constant without quote characters, so it is put in a literal as it is.
	"aceSchemaComment": func() string { return AceSchemaComment },
}

type Templates struct {
	EstimateRowCount     *template.Template
	GetPrimaryKey        *template.Template
	GetColumns           *template.Template
	GetCastTypes         *template.Template
	GetBoundTypes        *template.Template
	GetTypeText          *template.Template
	GetCollations        *template.Template
	CheckUserPrivileges  *template.Template
	SpockNodeAndSubInfo  *template.Template
	SpockRepSetInfo      *template.Template
	GetSpockNodeNames    *template.Template
	CheckSchemaExists    *template.Template
	CheckTableExists     *template.Template
	GetRelationsInSchema *template.Template
	GetFunctionsInSchema *template.Template
	GetIndicesInSchema   *template.Template
	CheckRepSetExists    *template.Template
	GetTablesInRepSet    *template.Template
	GetPkeyColumnTypes   *template.Template
	GetRelationTree      *template.Template

	// Structure-comparison descriptors. Each reads one aspect of table
	// structure for every table named in $2, scoped to schema $1. Each
	// query is small, independently readable, and testable.
	GetColumnDescriptors     *template.Template
	GetReplicaIdentityKey    *template.Template
	GetConstraintDescriptors *template.Template
	GetPartitionDescriptors  *template.Template
	GetDomainDescriptors     *template.Template
	GetRangeDescriptors      *template.Template
	GetCompositeAttributes   *template.Template
	GetEnumLabels            *template.Template
	GetTypeReferences        *template.Template
	GetDatabaseLocale        *template.Template
	QuoteIdentifiers         *template.Template

	CreateMetadataTable       *template.Template
	CreateSimpleMtreeTable    *template.Template
	CreateMtreeLeafIndex      *template.Template
	ListMtreeLeafIndexes      *template.Template
	DropMtreeLeafIndex        *template.Template
	FindLeafOutOfOrder        *template.Template
	CreateCompositeType       *template.Template
	DropCompositeType         *template.Template
	CreateCompositeMtreeTable *template.Template
	CreateXORFunction         *template.Template
	UpdateMetadata            *template.Template
	TDBlockHashSQL            *template.Template
	MtreeLeafHashSQL          *template.Template
	UpdateLeafHashes          *template.Template
	UpdateLeafHashesBatch     *template.Template

	ClearDirtyFlags            *template.Template
	MarkLeavesDirtyByPositions *template.Template
	LockLeaf                   *template.Template
	SetLeafHashClean           *template.Template
	BuildParentNodes           *template.Template
	GetRootNode                *template.Template
	GetNodeChildren            *template.Template
	GetLeafRanges              *template.Template
	GetLeafRangesExpanded      *template.Template
	GetRowCountEstimate        *template.Template

	DeleteParentNodes             *template.Template
	GetMaxNodePosition            *template.Template
	UpdateNodePositionsTemp       *template.Template
	DeleteBlock                   *template.Template
	UpdateNodePositionsSequential *template.Template
	FindBlocksToMerge             *template.Template
	FindBlocksToMergeExpanded     *template.Template
	GetBlockSizeFromMetadata      *template.Template
	GetMaxNodeLevel               *template.Template
	CompareBlocksSQL              *template.Template

	GetAceSchemaComment              *template.Template
	ListCDCNames                     *template.Template
	DropAceSchema                    *template.Template
	DropMetadataTable                *template.Template
	DropMtreeTable                   *template.Template
	GetBlockWithCount                *template.Template
	GetBlockWithCountExpanded        *template.Template
	UpdateNodePosition               *template.Template
	GetDirtyAndNewBlocksExpanded     *template.Template
	GetLeavesByPositionsExpanded     *template.Template
	FindBlocksToSplitExpanded        *template.Template
	ResetPositionsByStartFromTemp    *template.Template
	GetBulkSplitPoints               *template.Template
	UpdateAllLeafNodePositionsToTemp *template.Template
	CreateCDCMetadataTable           *template.Template
	UpdateCDCMetadata                *template.Template
	AlterPublicationAddTable         *template.Template
	AnalyzeTable                     *template.Template
	CanAnalyzeTable                  *template.Template
	CreatePublication                *template.Template
	CreateReplicationSlot            *template.Template
	DropPublication                  *template.Template
	DropReplicationSlot              *template.Template
	DropCDCMetadataTable             *template.Template
	GetCDCMetadata                   *template.Template
	UpdateMtreeCounters              *template.Template
	GetReplicationSlotPID            *template.Template
	TerminateBackend                 *template.Template
	CheckPIDExists                   *template.Template
	CreateAceSchema                  *template.Template
	ListAceSchemaGrantees            *template.Template
	RevokeAceSchema                  *template.Template
	AlterPublicationDropTable        *template.Template
	PublicationExists                *template.Template
	GetPublicationRelations          *template.Template
	DeleteMetadata                   *template.Template
	RemoveTableFromCDCMetadata       *template.Template
	GetSpockOriginLSNForNode         *template.Template
	GetSpockSlotLSNForNode           *template.Template
	GetNativeOriginLSNForNode        *template.Template
	GetNativeSlotLSNForNode          *template.Template
	GetReplicationOriginNames        *template.Template
	GetNativeNodeOriginNames         *template.Template
	MetadataTableCurrent             *template.Template
	GetHashVersion                   *template.Template
	GetHashEncoding                  *template.Template
	GetTableShapeColumns             *template.Template
	GetTreeState                     *template.Template
	SetTreeInvalid                   *template.Template
	UpdateTreeShape                  *template.Template
	MarkAllLeavesDirty               *template.Template
	UpdateHashVersion                *template.Template
	GetReplicationOriginByName       *template.Template
	CreateReplicationOrigin          *template.Template
	SetupReplicationOriginSession    *template.Template
	ResetReplicationOriginSession    *template.Template
	SetupReplicationOriginXact       *template.Template
	ResetReplicationOriginXact       *template.Template

	InitCDCMetadata     *template.Template
	CurrentWalInsertLSN *template.Template
}

var SQLTemplates = Templates{
	// hash_version has no default: UpdateMetadata always sets it to the
	// version that hashed the leaves. A default would record a wrong version
	// for a row inserted without it. hash_encoding is the basis encoding of
	// the leaf hashes.
	CreateMetadataTable: template.Must(template.New("createMetadataTable").Funcs(aceTemplateFuncs).Parse(`
		CREATE TABLE IF NOT EXISTS {{aceSchema}}.ace_mtree_metadata (
			schema_name text,
			table_name text,
			total_rows bigint,
			block_size int,
			num_blocks int,
			is_composite boolean NOT NULL DEFAULT false,
			hash_version int NOT NULL,
			hash_encoding text,
			last_updated timestamptz,
			table_shape jsonb NOT NULL,
			valid_from_lsn pg_lsn,
			state text NOT NULL DEFAULT 'valid',
			invalid_reason text,
			PRIMARY KEY (schema_name, table_name)
		)`),
	),
	CreatePublication: template.Must(template.New("createPublication").Parse(`
		CREATE PUBLICATION {{.PublicationName}}
	`)),
	CreateReplicationSlot: template.Must(template.New("createReplicationSlot").Parse(`
		SELECT pg_create_logical_replication_slot('{{.SlotName}}', 'pgoutput')
	`)),

	AlterPublicationAddTable: template.Must(template.New("alterPublicationAddTable").Parse(`
		ALTER PUBLICATION {{.PublicationName}} ADD TABLE {{.TableName}}
	`)),

	AnalyzeTable: template.Must(template.New("analyzeTable").Parse(`
		ANALYZE {{.TableName}}
	`)),

	// The rule of the server for ANALYZE. A role that does not pass it gets
	// a WARNING, and the server skips the table without an error. The owner
	// of the database may analyze every table that is not shared. From
	// PostgreSQL 17 a role needs the MAINTAIN privilege on the table; before
	// 17 it needs to be the owner of the table. A superuser passes both.
	CanAnalyzeTable: template.Must(template.New("canAnalyzeTable").Parse(`
		SELECT
			pg_catalog.pg_has_role(d.datdba, 'USAGE')
			OR CASE
				WHEN pg_catalog.current_setting('server_version_num')::int >= 170000
				THEN pg_catalog.has_table_privilege(c.oid, 'MAINTAIN')
				ELSE pg_catalog.pg_has_role(c.relowner, 'USAGE')
			END
		FROM
			pg_catalog.pg_class c
			JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
			JOIN pg_catalog.pg_database d ON d.datname = pg_catalog.current_database()
		WHERE
			n.nspname = $1
			AND c.relname = $2
	`)),

	// ONLY: without it, PostgreSQL drops the inheritance children too and
	// fails if one of them is not in the publication.
	AlterPublicationDropTable: template.Must(template.New("alterPublicationDropTable").Parse(`
		ALTER PUBLICATION {{.PublicationName}} DROP TABLE ONLY {{.TableName}}
	`)),

	PublicationExists: template.Must(template.New("publicationExists").Parse(`
		SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_publication WHERE pubname = $1)
	`)),

	// The relations named in the publication itself; a partition that is
	// published through its root is not listed.
	GetPublicationRelations: template.Must(template.New("getPublicationRelations").Parse(`
		SELECT n.nspname, c.relname
		FROM pg_catalog.pg_publication p
		JOIN pg_catalog.pg_publication_rel pr ON pr.prpubid = p.oid
		JOIN pg_catalog.pg_class c ON c.oid = pr.prrelid
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE p.pubname = $1
		ORDER BY n.nspname, c.relname
	`)),

	RemoveTableFromCDCMetadata: template.Must(template.New("removeTableFromCDCMetadata").Funcs(aceTemplateFuncs).Parse(`
		UPDATE {{aceSchema}}.ace_cdc_metadata
		SET tables = array_remove(tables, $1)
		WHERE publication_name = $2
	`)),

	UpdateCDCMetadata: template.Must(template.New("updateCdcMetadata").Funcs(aceTemplateFuncs).Parse(`
		INSERT INTO
			{{aceSchema}}.ace_cdc_metadata (
				publication_name,
				slot_name,
				start_lsn,
				tables,
				last_updated
			)
		VALUES
			(
				$1,
				$2,
				$3,
				$4,
				current_timestamp
			)
		ON CONFLICT (publication_name) DO
		UPDATE
		SET
			slot_name = EXCLUDED.slot_name,
			start_lsn = EXCLUDED.start_lsn,
			tables = EXCLUDED.tables,
			last_updated = EXCLUDED.last_updated
	`)),

	// On conflict every column including pub_commit_lsn is refreshed,
	// since reaching this path means a re-init produced a fresh
	// publication with a new commit LSN that later reads must see.
	InitCDCMetadata: template.Must(template.New("initCdcMetadata").Funcs(aceTemplateFuncs).Parse(`
		INSERT INTO
			{{aceSchema}}.ace_cdc_metadata (
				publication_name,
				slot_name,
				start_lsn,
				pub_commit_lsn,
				tables,
				last_updated
			)
		VALUES
			(
				$1,
				$2,
				$3,
				$4,
				$5,
				current_timestamp
			)
		ON CONFLICT (publication_name) DO
		UPDATE
		SET
			slot_name = EXCLUDED.slot_name,
			start_lsn = EXCLUDED.start_lsn,
			pub_commit_lsn = EXCLUDED.pub_commit_lsn,
			tables = EXCLUDED.tables,
			last_updated = EXCLUDED.last_updated
	`)),

	DropPublication: template.Must(template.New("dropPublication").Parse(`
		DROP PUBLICATION IF EXISTS {{.PublicationName}}
	`)),
	DropReplicationSlot: template.Must(template.New("dropReplicationSlot").Parse(`
		SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1
	`)),
	GetReplicationSlotPID: template.Must(template.New("getReplicationSlotPID").Parse(`
		SELECT active_pid FROM pg_replication_slots WHERE slot_name = $1 AND active = true
	`)),
	TerminateBackend: template.Must(template.New("terminateBackend").Parse(`
		SELECT pg_terminate_backend($1)
	`)),
	CheckPIDExists: template.Must(template.New("checkPIDExists").Parse(`
		SELECT pid FROM pg_stat_activity WHERE pid = $1
	`)),
	DropCDCMetadataTable: template.Must(template.New("dropCDCMetadataTable").Funcs(aceTemplateFuncs).Parse(`
		DROP TABLE IF EXISTS {{aceSchema}}.ace_cdc_metadata
	`)),

	// pub_commit_lsn is extracted via to_jsonb(row) ->> 'pub_commit_lsn' so
	// the query still works on pre-migration ace_cdc_metadata tables
	// missing that column: ->> then returns NULL and COALESCE yields an
	// empty string, treated as "invariant uncheckable, warn and skip".
	// CreateCDCMetadataTable's additive ALTER TABLE backfills the column
	// on the next MtreeInit so later reads use it directly.
	GetCDCMetadata: template.Must(template.New("getCDCMetadata").Funcs(aceTemplateFuncs).Parse(`
		SELECT
			m.slot_name,
			m.start_lsn,
			m.tables,
			COALESCE(to_jsonb(m) ->> 'pub_commit_lsn', '') AS pub_commit_lsn
		FROM
			{{aceSchema}}.ace_cdc_metadata AS m
		WHERE
			m.publication_name = $1
	`)),

	// The leaf of a key is the leaf with the largest range_start that is not
	// greater than the key. The leaves cover the key space without gaps, and
	// range_end is the range_start of the next leaf, so a key equal to the
	// range_end of a leaf belongs to the next leaf only. The first leaf
	// (node_position = 0) has no lower bound: a key below every range_start
	// belongs to it. An empty leaf, whose range_end equals its range_start,
	// owns no key and is skipped: it can have the same range_start as the
	// leaf that owns the keys. The bound columns have the collation of the key
	// columns, so the comparison has the order the leaves were cut in, and the
	// leaf index on (range_start, node_position) gives each key with one
	// probe. No COLLATE in the lookup: it would keep the planner from that
	// index.
	//
	// Arrays are the text[] parameters of the operations and of each key
	// column; KeyColumns names the key columns, and KeyValue builds the key
	// of the tree from them.
	UpdateMtreeCounters: template.Must(template.New("updateMtreeCounters").Parse(`
		WITH pkeys_to_update AS (
			SELECT k.op, {{.KeyValue}} AS pkey
			FROM unnest({{.Arrays}}) AS k(op, {{.KeyColumns}})
		),
		blocks_to_update AS (
			SELECT
				l.node_position,
				SUM(CASE WHEN p.op = 'insert' THEN 1 ELSE 0 END) AS insert_count,
				SUM(CASE WHEN p.op = 'delete' THEN 1 ELSE 0 END) AS delete_count
			FROM
				pkeys_to_update p
				CROSS JOIN LATERAL (
					SELECT coalesce((
						SELECT mt.node_position
						FROM {{.MtreeTable}} mt
						WHERE mt.node_level = 0
							AND mt.range_start <= p.pkey
							AND (mt.range_end IS NULL OR mt.range_end > mt.range_start)
						ORDER BY mt.range_start DESC, mt.node_position DESC
						LIMIT 1), 0) AS node_position
				) l
			GROUP BY
				l.node_position
		)
		UPDATE
			{{.MtreeTable}} mt
		SET
			dirty = true,
			inserts_since_tree_update = mt.inserts_since_tree_update + b.insert_count,
			deletes_since_tree_update = mt.deletes_since_tree_update + b.delete_count,
			last_modified = current_timestamp
		FROM
			blocks_to_update b
		WHERE
			mt.node_level = 0
			AND mt.node_position = b.node_position;
	`)),

	CreateCDCMetadataTable: template.Must(template.New("createCDCMetadataTable").Funcs(aceTemplateFuncs).Parse(`
		CREATE TABLE IF NOT EXISTS {{aceSchema}}.ace_cdc_metadata (
			publication_name text PRIMARY KEY,
			slot_name text,
			start_lsn text,
			pub_commit_lsn text,
			tables text[],
			last_updated timestamptz
		);
		-- Forward-compatible addition for clusters that ran older versions.
		ALTER TABLE {{aceSchema}}.ace_cdc_metadata
			ADD COLUMN IF NOT EXISTS pub_commit_lsn text;`),
	),
	// The key columns come in the order of the primary-key index. Every
	// query that compares or sorts keys (ROW(...) comparisons, ORDER BY,
	// the slicer's index walk) needs this order to use the index.
	GetPrimaryKey: template.Must(template.New("getPrimaryKey").Parse(`
		SELECT
			a.attname
		FROM
			pg_catalog.pg_constraint con
			JOIN pg_catalog.pg_class c ON c.oid = con.conrelid
			JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
			CROSS JOIN LATERAL unnest(con.conkey) WITH ORDINALITY AS k(attnum, ord)
			JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid
			AND a.attnum = k.attnum
		WHERE
			con.contype = 'p'
			AND n.nspname = $1
			AND c.relname = $2
		ORDER BY
			k.ord;
	`)),
	GetColumns: template.Must(template.New("getColumns").Parse(`
		SELECT
			a.attname AS column_name,
			pg_catalog.format_type(a.atttypid, a.atttypmod) AS data_type,
			a.attgenerated <> '' AS generated,
			EXISTS (
				SELECT 1 FROM pg_catalog.pg_constraint con
				WHERE con.conrelid = c.oid AND con.contype = 'p'
					AND a.attnum = ANY (con.conkey)
			) AS in_key
		FROM
			pg_catalog.pg_attribute a
			JOIN pg_catalog.pg_class c ON a.attrelid = c.oid
			JOIN pg_catalog.pg_type t ON a.atttypid = t.oid
			LEFT JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid
		WHERE
			c.relname = $2
			AND n.nspname = $1
			AND c.relkind IN ('r', 'p', 'f', 'v')
			AND a.attnum > 0
			AND NOT a.attisdropped;
	`)),
	// GetCastTypes follows a domain down to its base type, through any
	// number of domains, and prints the last type with the modifier -1. A
	// type outside pg_catalog is printed with its schema, and an array of
	// such a type by the name of the array type, such as "s"._mood.
	GetCastTypes: template.Must(template.New("getCastTypes").Parse(`
		WITH RECURSIVE b(attnum, attname, typ, depth) AS (
			SELECT a.attnum, a.attname, a.atttypid, 0
			FROM
				pg_catalog.pg_attribute a
				JOIN pg_catalog.pg_class c ON a.attrelid = c.oid
				JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid
			WHERE
				n.nspname = $1
				AND c.relname = $2
				AND a.attnum > 0
				AND NOT a.attisdropped
			UNION ALL
			SELECT b.attnum, b.attname, t.typbasetype, b.depth + 1
			FROM b JOIN pg_catalog.pg_type t ON t.oid = b.typ
			WHERE t.typtype = 'd'
		)
		SELECT DISTINCT ON (b.attnum)
			b.attname,
			CASE
				WHEN t.typnamespace = 'pg_catalog'::pg_catalog.regnamespace
				THEN pg_catalog.format_type(t.oid, -1)
				ELSE pg_catalog.quote_ident(tn.nspname) || '.' || pg_catalog.quote_ident(t.typname)
			END
		FROM
			b
			JOIN pg_catalog.pg_type t ON t.oid = b.typ
			JOIN pg_catalog.pg_namespace tn ON tn.oid = t.typnamespace
		ORDER BY b.attnum, b.depth DESC;
	`)),
	// GetBoundTypes prints the type of each column of a relation: a type in
	// pg_catalog by format_type with the modifier of the column, any other
	// type by its quoted schema and name. The quoted, schema-qualified name
	// of the collation of the column follows after COLLATE. The rows come in
	// the order of the columns. A relation that does not exist gives no rows.
	GetBoundTypes: template.Must(template.New("getBoundTypes").Parse(`
		SELECT
			a.attname,
			CASE
				WHEN t.typnamespace = 'pg_catalog'::pg_catalog.regnamespace
				THEN pg_catalog.format_type(t.oid, a.atttypmod)
				ELSE pg_catalog.quote_ident(tn.nspname) || '.' || pg_catalog.quote_ident(t.typname)
			END
			|| coalesce(' COLLATE ' || pg_catalog.quote_ident(cn.nspname) || '.' || pg_catalog.quote_ident(co.collname), '')
		FROM
			pg_catalog.pg_attribute a
			JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
			JOIN pg_catalog.pg_namespace tn ON tn.oid = t.typnamespace
			LEFT JOIN pg_catalog.pg_collation co ON co.oid = a.attcollation
			LEFT JOIN pg_catalog.pg_namespace cn ON cn.oid = co.collnamespace
		WHERE
			a.attrelid = pg_catalog.to_regclass($1)
			AND a.attnum > 0
			AND NOT a.attisdropped
		ORDER BY a.attnum
	`)),
	// GetTypeText prints a type outside pg_catalog by its quoted schema and
	// name, the form in which a column of this type reads back as a bound
	// type. A type that does not exist gives no row.
	GetTypeText: template.Must(template.New("getTypeText").Parse(`
		SELECT pg_catalog.quote_ident(tn.nspname) || '.' || pg_catalog.quote_ident(t.typname)
		FROM
			pg_catalog.pg_type t
			JOIN pg_catalog.pg_namespace tn ON tn.oid = t.typnamespace
		WHERE t.oid = pg_catalog.to_regtype($1)
	`)),
	// GetCollations takes the collation of the column itself, which is also
	// the collation of the primary key index on the column. For the default
	// collation the provider, the locale and the ICU rules are these of the
	// database. The fields are read through to_jsonb, because their names
	// differ by server version.
	GetCollations: template.Must(template.New("getCollations").Parse(`
		SELECT
			a.attname,
			pg_catalog.quote_ident(cn.nspname) || '.' || pg_catalog.quote_ident(co.collname),
			dflt.is_default,
			coalesce(CASE WHEN dflt.is_default THEN db.j->>'datlocprovider'
				ELSE cj.j->>'collprovider' END, ''),
			coalesce(CASE WHEN dflt.is_default THEN db.j->>'datcollate'
				ELSE cj.j->>'collcollate' END, ''),
			coalesce(CASE WHEN dflt.is_default
				THEN coalesce(db.j->>'datlocale', db.j->>'daticulocale')
				ELSE coalesce(cj.j->>'colllocale', cj.j->>'colliculocale') END, ''),
			coalesce(CASE WHEN dflt.is_default THEN db.j->>'daticurules'
				ELSE cj.j->>'collicurules' END, ''),
			co.collisdeterministic
		FROM
			pg_catalog.pg_attribute a
			JOIN pg_catalog.pg_class c ON a.attrelid = c.oid
			JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid
			JOIN pg_catalog.pg_collation co ON co.oid = a.attcollation
			JOIN pg_catalog.pg_namespace cn ON co.collnamespace = cn.oid
			CROSS JOIN LATERAL (
				SELECT co.collname = 'default' AND cn.nspname = 'pg_catalog' AS is_default
			) dflt
			CROSS JOIN LATERAL (SELECT pg_catalog.to_jsonb(co) AS j) cj
			CROSS JOIN (
				SELECT pg_catalog.to_jsonb(d) AS j
				FROM pg_catalog.pg_database d
				WHERE d.datname = pg_catalog.current_database()
			) db
		WHERE
			n.nspname = $1
			AND c.relname = $2
			AND a.attnum > 0
			AND NOT a.attisdropped
	`)),
	CheckUserPrivileges: template.Must(template.New("checkUserPrivileges").Parse(`
		WITH params AS (
			SELECT
				$1 :: text AS username,
				$2 :: text AS schema_name,
				$3 :: text AS table_name
		),
		-- The privilege checks take the table's OID: resolving a name
		-- needs schema USAGE and would fail instead of returning false.
		table_check AS (
			SELECT
				c.oid
			FROM
				pg_class c
				JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE
				n.nspname = (
					SELECT
						schema_name
					FROM
						params
				)
				AND c.relname = (
					SELECT
						table_name
					FROM
						params
				)
		)
		SELECT
			CASE
				WHEN EXISTS (
					SELECT
						1
					FROM
						table_check
				) THEN has_table_privilege(
					(
						SELECT
							username
						FROM
							params
					),
					(
						SELECT
							oid
						FROM
							table_check
					),
					'SELECT'
				)
				ELSE FALSE
			END AS table_select,
			has_schema_privilege(
				(
					SELECT
						username
					FROM
						params
				),
				(
					SELECT
						schema_name
					FROM
						params
				),
				'CREATE'
			) AS table_create,
			CASE
				WHEN EXISTS (
					SELECT
						1
					FROM
						table_check
				) THEN has_table_privilege(
					(
						SELECT
							username
						FROM
							params
					),
					(
						SELECT
							oid
						FROM
							table_check
					),
					'INSERT'
				)
				ELSE FALSE
			END AS table_insert,
			CASE
				WHEN EXISTS (
					SELECT
						1
					FROM
						table_check
				) THEN has_table_privilege(
					(
						SELECT
							username
						FROM
							params
					),
					(
						SELECT
							oid
						FROM
							table_check
					),
					'UPDATE'
				)
				ELSE FALSE
			END AS table_update,
			CASE
				WHEN EXISTS (
					SELECT
						1
					FROM
						table_check
				) THEN has_table_privilege(
					(
						SELECT
							username
						FROM
							params
					),
					(
						SELECT
							oid
						FROM
							table_check
					),
					'DELETE'
				)
				ELSE FALSE
			END AS table_delete,
			-- has_table_privilege ignores schema USAGE, which every query
			-- on the table also needs.
			has_schema_privilege(
				(
					SELECT
						username
					FROM
						params
				),
				(
					SELECT
						schema_name
					FROM
						params
				),
				'USAGE'
			) AS schema_usage,
			-- True when SELECT is granted on some columns. Lets callers
			-- explain a false table_select caused by column-level grants.
			CASE
				WHEN EXISTS (
					SELECT
						1
					FROM
						table_check
				) THEN has_any_column_privilege(
					(
						SELECT
							username
						FROM
							params
					),
					(
						SELECT
							oid
						FROM
							table_check
					),
					'SELECT'
				)
				ELSE FALSE
			END AS column_select;
	`)),
	SpockNodeAndSubInfo: template.Must(template.New("spockNodeAndSubInfo").Parse(`
		SELECT
			n.node_id::bigint,
			n.node_name,
			n.location,
			n.country,
			s.sub_id::bigint,
			s.sub_name,
			s.sub_enabled,
			s.sub_replication_sets,
			COALESCE(o.node_name, '') AS sub_origin_name
		FROM
			spock.node n
			LEFT OUTER JOIN spock.subscription s ON s.sub_target = n.node_id
			LEFT OUTER JOIN spock.node o ON o.node_id = s.sub_origin
		WHERE
			s.sub_name IS NOT NULL;
	`)),
	SpockRepSetInfo: template.Must(template.New("spockRepSetInfo").Parse(`
		SELECT
			set_name,
			array_agg(nspname || '.' || relname ORDER BY nspname, relname) as relname
		FROM (
			SELECT
				set_name,
				nspname,
				relname
			FROM
				spock.tables
			WHERE
				set_name IS NOT NULL
			ORDER BY
				set_name, nspname, relname
		) subquery
		GROUP BY
			set_name
		ORDER BY
			set_name;
	`)),
	GetSpockNodeNames: template.Must(template.New("getSpockNodeNames").Parse(`
		SELECT
			node_id::text,
			node_name
		FROM
			spock.node;
	`)),
	CheckSchemaExists: template.Must(template.New("checkSchemaExists").Parse(
		`SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1);`,
	)),
	CheckTableExists: template.Must(template.New("checkTableExists").Parse(`
		SELECT EXISTS (
			SELECT 1
			FROM pg_catalog.pg_class c
				JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname = $1 AND c.relname = $2
		);
	`)),
	// GetRelationTree walks pg_inherits from one table down to every
	// descendant in a single query. Depth 0 is the table itself. relkind
	// tells heap (r), partitioned (p), and foreign (f) relations apart.
	GetRelationTree: template.Must(template.New("getRelationTree").Parse(`
		WITH RECURSIVE tree AS (
			SELECT c.oid, c.relkind, 0 AS depth, NULL::oid AS parent_oid
			FROM pg_catalog.pg_class c
			JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname = $1 AND c.relname = $2
		  UNION ALL
			SELECT c.oid, c.relkind, t.depth + 1, i.inhparent
			FROM tree t
			JOIN pg_catalog.pg_inherits i ON i.inhparent = t.oid
			JOIN pg_catalog.pg_class c ON c.oid = i.inhrelid
		)
		SELECT
			n.nspname,
			c.relname,
			t.relkind::text,
			t.depth,
			COALESCE(pn.nspname || '.' || pc.relname, '') AS parent
		FROM tree t
		JOIN pg_catalog.pg_class c ON c.oid = t.oid
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		LEFT JOIN pg_catalog.pg_class pc ON pc.oid = t.parent_oid
		LEFT JOIN pg_catalog.pg_namespace pn ON pn.oid = pc.relnamespace
		ORDER BY t.depth, n.nspname, c.relname;
	`)),
	// GetRelationsInSchema lists the relations of one schema whose relkind
	// is in $2. GetTablesInSchema, GetForeignTablesInSchema and
	// GetViewsInSchema pass the relkinds they want.
	GetRelationsInSchema: template.Must(template.New("getRelationsInSchema").Parse(`
		SELECT
			c.relname
		FROM
			pg_catalog.pg_class c
			JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE
			n.nspname = $1
			AND c.relkind = ANY($2::text[]::"char"[])
		ORDER BY
			c.relname;
	`)),
	GetFunctionsInSchema: template.Must(template.New("getFunctionsInSchema").Parse(`
		SELECT
			p.proname || '(' || COALESCE(pg_get_function_identity_arguments(p.oid), '') || ')' as function_signature
		FROM
			pg_proc p
			LEFT JOIN pg_namespace n ON p.pronamespace = n.oid
		WHERE
			n.nspname = $1;
	`)),
	GetIndicesInSchema: template.Must(template.New("getIndicesInSchema").Parse(
		`SELECT indexname FROM pg_indexes WHERE schemaname = $1;`,
	)),
	CheckRepSetExists: template.Must(template.New("checkRepSetExists").Parse(
		`SELECT EXISTS(SELECT 1 FROM spock.replication_set WHERE set_name = $1);`,
	)),
	GetTablesInRepSet: template.Must(template.New("getTablesInRepSet").Parse(
		`SELECT nspname, relname FROM spock.tables WHERE set_name = $1;`,
	)),
	GetPkeyColumnTypes: template.Must(template.New("getPkeyColumnTypes").Parse(`
		SELECT
			a.attname,
			pg_catalog.format_type(a.atttypid, a.atttypmod)
		FROM
			pg_catalog.pg_attribute a
			JOIN pg_catalog.pg_class c ON a.attrelid = c.oid
			JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid
		WHERE
			n.nspname = $1
			AND c.relname = $2
			AND a.attname = ANY($3::text[])
			AND a.attnum > 0 AND NOT a.attisdropped;
	`)),
	// GetColumnDescriptors reads every property of every live, non-dropped
	// column of the given tables that structure comparison cares about:
	// type, nullability, identity/generated-ness, any per-column options,
	// the collation and its version, and the default expression. Ordered
	// by column name, since column order carries no structural meaning.
	//
	// A column's type identity is carried as (type_namespace, type_name,
	// atttypmod), which stays meaningful across independently initialized
	// clusters even though object OIDs differ between them. atttypid is
	// selected only so CollectSnapshot can use it, on this node's own
	// connection, to fetch domain/range/composite/enum descriptors for
	// the types actually in play.
	//
	// type_kind is pg_type.typtype: 'b' base, 'd' domain, 'e' enum,
	// 'r' range, 'c' composite. It lets the comparison layer decide
	// whether a type-name mismatch can be reasoned about via the
	// built-in narrowing tables or must be treated as a plain difference.
	GetColumnDescriptors: template.Must(template.New("getColumnDescriptors").Parse(`
		SELECT
			c.relname,
			a.attname,
			a.atttypid,
			a.atttypmod,
			pg_catalog.format_type(a.atttypid, a.atttypmod) AS type_text,
			tn.nspname                                       AS type_namespace,
			-- An array type is named by its element type plus "[]". The
			-- server chooses the name of an array type by itself, and adds
			-- underscores to it when the name is taken, so the same array
			-- type can have another name on another node.
			COALESCE(et.typname || '[]', t.typname)          AS type_name,
			t.typtype::text                                  AS type_kind,
			a.attnotnull,
			a.attidentity::text,
			a.attgenerated::text,
			-- attoptions keeps the order the options were applied in, so the
			-- same options set in a different order would compare unequal.
			-- Sorted here as GetDomainDescriptors sorts a domain's CHECKs.
			-- Entries are keyword=value from a fixed set of keywords.
			-- The server adds the pg_attver key by itself. Its value comes
			-- from the WAL position of each node, so two nodes with the
			-- same column almost always hold different values. A user
			-- cannot set it, so it is not part of the structure.
			COALESCE((
				SELECT string_agg(opt, ',' ORDER BY opt)
				FROM pg_catalog.unnest(a.attoptions) AS opt
				WHERE NOT pg_catalog.starts_with(opt, 'pg_attver=')
			), '')                                           AS options,
			-- A collation's identity is (namespace, name), for the same
			-- reason a type's is: two schemas can each hold a collation
			-- named "en_US" that resolve differently.
			COALESCE(cn.nspname, '')                         AS collnamespace,
			COALESCE(co.collname, '')                        AS collname,
			COALESCE(co.collprovider::text, '')              AS collprovider,
			-- collversion is what the catalog recorded when the collation
			-- was created or last REFRESHed - NOT the version of the
			-- collation library running now. An unrefreshed glibc upgrade
			-- leaves this string matching on both nodes while the two nodes
			-- actually sort differently, so GetDatabaseLocale is what
			-- catches the common case; this field only catches a node whose
			-- catalog was refreshed against a different library.
			COALESCE(co.collversion, '')                     AS collversion,
			-- A sequence owned by the column, as serial makes it, is
			-- written as <owned sequence> in the default. Its name depends
			-- on the history of the node: serial adds a number when the
			-- name is taken, and a renamed table keeps the old name of its
			-- sequence. Sequences are not compared, and the name does not
			-- change the values of the column. A sequence that the column
			-- does not own keeps its name.
			COALESCE(CASE
				WHEN own.seq IS NULL THEN pg_catalog.pg_get_expr(ad.adbin, ad.adrelid)
				ELSE pg_catalog.replace(
					pg_catalog.pg_get_expr(ad.adbin, ad.adrelid),
					'''' || pg_catalog.replace(own.seq::pg_catalog.regclass::text, '''', '''''')
						|| '''::regclass',
					'<owned sequence>')
			END, '')                                         AS default_expr
		FROM pg_catalog.pg_class c
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid
		JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
		JOIN pg_catalog.pg_namespace tn ON tn.oid = t.typnamespace
		LEFT JOIN pg_catalog.pg_type et
			ON t.typtype = 'b' AND et.oid = t.typelem AND et.typarray = t.oid
		LEFT JOIN pg_catalog.pg_attrdef ad ON ad.adrelid = a.attrelid AND ad.adnum = a.attnum
		-- The sequence that the column owns (deptype 'a') and that its
		-- default uses.
		LEFT JOIN LATERAL (
			SELECT own_dep.objid AS seq
			FROM pg_catalog.pg_depend own_dep
			JOIN pg_catalog.pg_class s
				ON s.oid = own_dep.objid AND s.relkind = 'S'
			JOIN pg_catalog.pg_depend use_dep
				ON use_dep.classid = 'pg_catalog.pg_attrdef'::pg_catalog.regclass
				AND use_dep.objid = ad.oid
				AND use_dep.refclassid = 'pg_catalog.pg_class'::pg_catalog.regclass
				AND use_dep.refobjid = own_dep.objid
			WHERE own_dep.classid = 'pg_catalog.pg_class'::pg_catalog.regclass
				AND own_dep.refclassid = 'pg_catalog.pg_class'::pg_catalog.regclass
				AND own_dep.refobjid = a.attrelid
				AND own_dep.refobjsubid = a.attnum
				AND own_dep.deptype = 'a'
			ORDER BY own_dep.objid
			LIMIT 1
		) own ON true
		LEFT JOIN pg_catalog.pg_collation co ON co.oid = a.attcollation
		LEFT JOIN pg_catalog.pg_namespace cn ON cn.oid = co.collnamespace
		WHERE n.nspname = $1
			AND c.relname = ANY($2::text[])
			AND a.attnum > 0
			AND NOT a.attisdropped
		-- COLLATE "C" on every text ordering in this file. Row order is an
		-- input to comparison wherever it is preserved rather than re-sorted
		-- (array_agg of a domain's CHECKs, a composite's attributes), and a
		-- database-default collation differing between two nodes would
		-- otherwise reorder identical catalogs. Pinning the collation costs
		-- nothing and removes the question.
		ORDER BY c.relname COLLATE "C", a.attname COLLATE "C";
	`)),
	// GetDomainDescriptors resolves what a domain (typtype='d') actually
	// constrains, for every domain OID in $1: one level of typbasetype,
	// so a domain-over-domain's further narrowing is only caught when
	// that inner domain is itself directly used by some compared column.
	// The base type is named portably (namespace, name, typmod), like a
	// column's own type. Constraints are aggregated as an array, one row
	// per domain, sorted by definition text, since CHECK (VALUE ...)
	// constraints on a domain get invented names like table constraints
	// do.
	//
	// $1 is an oid[] gathered from this node's own GetColumnDescriptors
	// result and stays local to this node; only the resolved names below
	// are compared across nodes.
	GetDomainDescriptors: template.Must(template.New("getDomainDescriptors").Parse(`
		SELECT
			t.oid,
			n.nspname,
			t.typname,
			bn.nspname                                            AS base_namespace,
			-- An array type is named by its element type plus "[]".
			COALESCE(bet.typname || '[]', bt.typname)             AS base_name,
			-- typtype belongs to the base type's identity: dropping an enum
			-- and recreating the name as a domain leaves (namespace, name)
			-- untouched, so without this the substitution is invisible.
			bt.typtype::text                                      AS base_kind,
			t.typtypmod,
			-- Display only, never compared: the base type as a person writes
			-- it, modifier included ("character varying(20)"), so a report
			-- about a domain narrowed from varchar(20) to varchar(10) shows
			-- the length rather than printing "varchar" on both sides. The
			-- comparison itself keys on (base_namespace, base_name,
			-- typtypmod) above, exactly as a column's type does.
			pg_catalog.format_type(t.typbasetype, t.typtypmod)    AS base_text,
			t.typnotnull,
			COALESCE(pg_catalog.pg_get_expr(t.typdefaultbin, 0), t.typdefault, '') AS default_expr,
			COALESCE(chk.defs, '{}')                              AS check_defs
		FROM pg_catalog.pg_type t
		JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace
		JOIN pg_catalog.pg_type bt ON bt.oid = t.typbasetype
		JOIN pg_catalog.pg_namespace bn ON bn.oid = bt.typnamespace
		LEFT JOIN pg_catalog.pg_type bet
			ON bt.typtype = 'b' AND bet.oid = bt.typelem AND bet.typarray = bt.oid
		LEFT JOIN LATERAL (
			SELECT array_agg(pg_catalog.pg_get_constraintdef(ct.oid, true) ORDER BY pg_catalog.pg_get_constraintdef(ct.oid, true) COLLATE "C") AS defs
			FROM pg_catalog.pg_constraint ct
			WHERE ct.contypid = t.oid AND ct.contype = 'c'
		) chk ON true
		WHERE t.oid = ANY($1::oid[]) AND t.typtype = 'd';
	`)),
	// GetRangeDescriptors resolves a range type's (typtype='r') subtype and
	// the functions/collation/opclass that define its ordering, since any
	// of these changes what "the same range" means. Functions are printed
	// via ::regprocedure::text for a portable, schema-qualified signature
	// (e.g. "public.my_canon(daterange)").
	GetRangeDescriptors: template.Must(template.New("getRangeDescriptors").Parse(`
		SELECT
			t.oid,
			n.nspname,
			t.typname,
			sn.nspname                                       AS subtype_namespace,
			-- An array type is named by its element type plus "[]".
			COALESCE(ste.typname || '[]', st.typname)       AS subtype_name,
			-- See base_kind in GetDomainDescriptors.
			st.typtype::text                                 AS subtype_kind,
			-- Collation and operator class are named (namespace, name) for
			-- the same reason types are: an unqualified opcname is only
			-- unique within one namespace and access method.
			CASE WHEN co.oid IS NULL THEN ''
				ELSE con.nspname || '.' || co.collname
			END                                              AS collation,
			CASE WHEN oc.oid IS NULL THEN ''
				ELSE ocn.nspname || '.' || oc.opcname
			END                                              AS opclass,
			CASE WHEN r.rngcanonical = 0 THEN '' ELSE r.rngcanonical::pg_catalog.regprocedure::text END AS canonical,
			CASE WHEN r.rngsubdiff = 0 THEN '' ELSE r.rngsubdiff::pg_catalog.regprocedure::text END     AS subtype_diff
		FROM pg_catalog.pg_type t
		JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace
		JOIN pg_catalog.pg_range r ON r.rngtypid = t.oid
		JOIN pg_catalog.pg_type st ON st.oid = r.rngsubtype
		JOIN pg_catalog.pg_namespace sn ON sn.oid = st.typnamespace
		LEFT JOIN pg_catalog.pg_type ste
			ON st.typtype = 'b' AND ste.oid = st.typelem AND ste.typarray = st.oid
		LEFT JOIN pg_catalog.pg_collation co ON co.oid = r.rngcollation
		LEFT JOIN pg_catalog.pg_namespace con ON con.oid = co.collnamespace
		LEFT JOIN pg_catalog.pg_opclass oc ON oc.oid = r.rngsubopc
		LEFT JOIN pg_catalog.pg_namespace ocn ON ocn.oid = oc.opcnamespace
		WHERE t.oid = ANY($1::oid[]) AND t.typtype = 'r';
	`)),
	// GetCompositeAttributes reads a composite type's (typtype='c') own
	// attributes, one row per attribute, ordered by attnum: a composite
	// type's attnum order is its wire/row-literal layout. The attnum value
	// itself is not returned. DROP ATTRIBUTE leaves a gap in it, and a dump
	// and restore of the same type has no gap, so the value differs between
	// nodes that hold the same type.
	GetCompositeAttributes: template.Must(template.New("getCompositeAttributes").Parse(`
		SELECT
			t.oid,
			n.nspname,
			t.typname,
			a.attname,
			an.nspname                                       AS attr_type_namespace,
			-- An array type is named by its element type plus "[]".
			COALESCE(aet.typname || '[]', at.typname)        AS attr_type_name,
			-- See base_kind in GetDomainDescriptors.
			at.typtype::text                                 AS attr_type_kind,
			a.atttypmod,
			-- Display only, never compared (see base_text above).
			pg_catalog.format_type(a.atttypid, a.atttypmod)  AS attr_type_text,
			CASE WHEN co.oid IS NULL THEN ''
				ELSE cn.nspname || '.' || co.collname
			END                                              AS collation
		FROM pg_catalog.pg_type t
		JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace
		JOIN pg_catalog.pg_attribute a ON a.attrelid = t.typrelid
		JOIN pg_catalog.pg_type at ON at.oid = a.atttypid
		JOIN pg_catalog.pg_namespace an ON an.oid = at.typnamespace
		LEFT JOIN pg_catalog.pg_type aet
			ON at.typtype = 'b' AND aet.oid = at.typelem AND aet.typarray = at.oid
		LEFT JOIN pg_catalog.pg_collation co ON co.oid = a.attcollation
		LEFT JOIN pg_catalog.pg_namespace cn ON cn.oid = co.collnamespace
		WHERE t.oid = ANY($1::oid[]) AND t.typtype = 'c'
			AND a.attnum > 0 AND NOT a.attisdropped
		ORDER BY t.oid, a.attnum;
	`)),
	// GetEnumLabels reads an enum type's (typtype='e') labels in
	// enumsortorder, since order is the defining property of an enum.
	GetEnumLabels: template.Must(template.New("getEnumLabels").Parse(`
		SELECT
			t.oid,
			n.nspname,
			t.typname,
			e.enumlabel
		FROM pg_catalog.pg_type t
		JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace
		JOIN pg_catalog.pg_enum e ON e.enumtypid = t.oid
		WHERE t.oid = ANY($1::oid[]) AND t.typtype = 'e'
		ORDER BY t.oid, e.enumsortorder;
	`)),
	// GetTypeReferences reports, for each type OID in $1, its typtype and
	// every other type it is built out of. The caller walks this to a fixed
	// point, so a type is compared however deeply it is buried.
	//
	// Looking only at a column's own typtype misses most of the interesting
	// cases: an array type is itself a base type ('b'), so a "status[]"
	// column hides the enum entirely, and a composite's attribute or a
	// domain's base type can be a user-defined type that no column mentions
	// directly. Every edge that can carry a user-defined type is reported:
	//
	//   typelem       array   -> element type (varlena arrays only, so that
	//                            point/line, which also set typelem, are not
	//                            mistaken for arrays)
	//   typbasetype   domain  -> base type, including domain over domain
	//   rngsubtype    range   -> subtype
	//   rngtypid      multirange -> its range (typtype 'm', PostgreSQL 14+)
	//   typrelid      composite -> each live attribute's type
	//
	// A zero OID means "no such edge". $1 and the OIDs returned are this
	// node's own and never leave it; only the descriptors resolved from them
	// are compared across nodes.
	GetTypeReferences: template.Must(template.New("getTypeReferences").Parse(`
		SELECT
			t.oid,
			t.typtype::text,
			CASE WHEN t.typlen = -1 AND t.typelem <> 0
				THEN t.typelem ELSE 0
			END                                                    AS element_oid,
			t.typbasetype                                          AS base_oid,
			COALESCE((
				SELECT r.rngsubtype FROM pg_catalog.pg_range r
				WHERE r.rngtypid = t.oid
			), 0)                                                  AS range_subtype_oid,
			COALESCE((
				SELECT r.rngtypid FROM pg_catalog.pg_range r
				WHERE r.rngmultitypid = t.oid
			), 0)                                                  AS multirange_range_oid,
			COALESCE((
				SELECT array_agg(a.atttypid ORDER BY a.attnum)
				FROM pg_catalog.pg_attribute a
				WHERE a.attrelid = t.typrelid
					AND a.attnum > 0
					AND NOT a.attisdropped
			), '{}'::oid[])                                        AS attribute_type_oids
		FROM pg_catalog.pg_type t
		WHERE t.oid = ANY($1::oid[]);
	`)),
	// GetDatabaseLocale reads the collation settings of the database this
	// connection is attached to.
	//
	// This is the collation fact that matters most for two nodes meant to
	// hold the same rows, and the one a per-column check cannot see: a text
	// column that does not name a collation resolves to the database
	// default, which appears in pg_attribute as the "default" collation on
	// every node regardless of what LC_COLLATE the database was actually
	// created with. Two nodes, one initdb'd en_US.UTF-8 and one C, therefore
	// agree column by column while sorting differently - and a unique index
	// that disagrees about which strings are duplicates is a data-loss
	// hazard, not a cosmetic one.
	//
	// The provider and locale columns are read through to_jsonb rather than
	// named directly, because their names move: datlocprovider arrived in
	// PostgreSQL 15, and the ICU locale is daticulocale in 15 and 16 but
	// datlocale from 17 on. Naming a column that does not exist fails at
	// parse time even on the branch that would not have executed, so the
	// version differences cannot be handled with a CASE; ->> on a row
	// converted to jsonb simply yields NULL for a key that is not there.
	GetDatabaseLocale: template.Must(template.New("getDatabaseLocale").Parse(`
		SELECT
			d.datname,
			d.datcollate,
			d.datctype,
			COALESCE(pg_catalog.to_jsonb(d) ->> 'datlocprovider', '') AS locale_provider,
			COALESCE(
				pg_catalog.to_jsonb(d) ->> 'datlocale',
				pg_catalog.to_jsonb(d) ->> 'daticulocale',
				''
			)                                                          AS locale
		FROM pg_catalog.pg_database d
		WHERE d.datname = pg_catalog.current_database();
	`)),
	// QuoteIdentifiers renders every distinct identifier in $1 the way
	// PostgreSQL itself would need to write it back to mean the same thing
	// unambiguously, using quote_ident() — the same function pg_dump and
	// this file's own deparse queries rely on, since correct quoting also
	// requires case folding and a reserved-word list that varies across
	// major versions. This keeps identifiers that collide when joined by
	// a bare "." (table "a.b" column "c" vs. table "a" column "b.c") from
	// colliding in a person-facing report either.
	QuoteIdentifiers: template.Must(template.New("quoteIdentifiers").Parse(`
		SELECT DISTINCT
			raw,
			pg_catalog.quote_ident(raw) AS quoted
		FROM pg_catalog.unnest($1::text[]) AS raw;
	`)),
	// GetReplicaIdentityKey reads, per table, the replica identity mode
	// (relreplident) and the key columns and operator classes of the index
	// that mode actually designates, in index-column order, since (a,b) and
	// (b,a) are not the same key.
	//
	// Which index that is depends on the mode: 'i' means the index flagged
	// indisreplident, and 'd' - the default, and the common case - means the
	// primary key. Resolving only the 'i' case would leave key_columns empty
	// for almost every real table, so the comparison layer would compare ""
	// against "" and report agreement no matter how the two nodes' primary
	// keys differed. Modes 'f' (whole row) and 'n' (nothing) designate no
	// index and come back empty; relreplident itself carries that.
	//
	// Exactly one index can match, so the aggregate is unambiguous: 'd'
	// looks only at indisprimary and 'i' only at indisreplident, and
	// PostgreSQL sets indisreplident on at most one index per table. The
	// ORDER BY/LIMIT is belt and braces, preferring an explicitly designated
	// index if a future PostgreSQL ever allows both flags at once.
	//
	// Expression index columns (indkey entry 0) have no pg_attribute row and
	// would be dropped silently by the join below. PostgreSQL rejects
	// expression indexes for both PRIMARY KEY and REPLICA IDENTITY USING
	// INDEX, so no such column can reach here; key_length is returned so the
	// caller can still verify that nothing was dropped.
	GetReplicaIdentityKey: template.Must(template.New("getReplicaIdentityKey").Parse(`
		SELECT
			c.relname,
			c.relreplident::text,
			COALESCE(key_cols.key_columns, '{}')     AS key_columns,
			COALESCE(key_cols.key_opclasses, '{}')   AS key_opclasses,
			COALESCE(key_cols.key_length, 0)         AS key_length
		FROM pg_catalog.pg_class c
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		LEFT JOIN LATERAL (
			SELECT
				array_agg(a.attname ORDER BY ik.ord)  AS key_columns,
				-- Named (namespace, name), the same way GetRangeDescriptors
				-- names a range's operator class: an unqualified opcname is
				-- only unique within one namespace and access method, so two
				-- nodes keying a column on same-named operator classes from
				-- different schemas - one ordering text by collation, one by
				-- byte pattern - would otherwise compare equal.
				array_agg(ocn.nspname || '.' || oc.opcname ORDER BY ik.ord)
					                                  AS key_opclasses,
				i.indnkeyatts                         AS key_length
			FROM pg_catalog.pg_index i
			-- indkey holds indnatts entries, but only the first indnkeyatts
			-- of them are key columns; the rest are INCLUDE payload, which
			-- is not part of the row identity. They were previously dropped
			-- only as a side effect of indclass being shorter than indkey -
			-- an out-of-bounds array access doing the filtering. Say it.
			JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS ik(attnum, ord)
				ON ik.ord <= i.indnkeyatts
			JOIN pg_catalog.pg_attribute a
				ON a.attrelid = i.indrelid AND a.attnum = ik.attnum
			-- int2vector/oidvector are 0-indexed by long-standing PostgreSQL
			-- convention, and WITH ORDINALITY starts at 1, hence "ord - 1".
			JOIN pg_catalog.pg_opclass oc ON oc.oid = i.indclass[(ik.ord - 1)::int]
			JOIN pg_catalog.pg_namespace ocn ON ocn.oid = oc.opcnamespace
			WHERE i.indrelid = c.oid
				AND (
					i.indisreplident
					OR (c.relreplident = 'd' AND i.indisprimary)
				)
			GROUP BY i.indexrelid, i.indisreplident, i.indnkeyatts
			ORDER BY i.indisreplident DESC
			LIMIT 1
		) key_cols ON true
		WHERE n.nspname = $1
			AND c.relname = ANY($2::text[]);
	`)),
	// GetConstraintDescriptors reads PRIMARY KEY, UNIQUE, CHECK, FOREIGN KEY
	// and EXCLUDE constraints. Omits the constraint's own name (conname):
	// PostgreSQL invents names for unnamed constraints, so the same
	// constraint can be named differently on two nodes with no structural
	// difference. Comparison goes by condef, so rows are ordered by
	// condef too.
	GetConstraintDescriptors: template.Must(template.New("getConstraintDescriptors").Parse(`
		SELECT
			c.relname,
			ct.contype::text,
			pg_catalog.pg_get_constraintdef(ct.oid, true) AS condef,
			ct.condeferrable,
			ct.convalidated
		FROM pg_catalog.pg_constraint ct
		JOIN pg_catalog.pg_class c ON c.oid = ct.conrelid
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = $1
			AND c.relname = ANY($2::text[])
			AND ct.contype IN ('p', 'u', 'c', 'f', 'x')
		-- The ordering expression is spelled out rather than referring to the
		-- "condef" output alias: an alias is only visible to ORDER BY when it
		-- stands alone, and adding COLLATE makes it an expression, where it
		-- is not.
		ORDER BY c.relname COLLATE "C", pg_catalog.pg_get_constraintdef(ct.oid, true) COLLATE "C";
	`)),
	// GetPartitionDescriptors reads, per table, its own partition bound (if
	// it is itself a partition of something) and its partitioning key (if
	// it is itself partitioned). A table can be both, neither, or one of
	// the two; empty strings mean "not applicable", not "unknown".
	GetPartitionDescriptors: template.Must(template.New("getPartitionDescriptors").Parse(`
		SELECT
			c.relname,
			COALESCE(pg_catalog.pg_get_expr(c.relpartbound, c.oid), '')  AS partition_bound,
			CASE WHEN c.relkind = 'p'
				THEN COALESCE(pg_catalog.pg_get_partkeydef(c.oid), '')
				ELSE ''
			END AS partition_key
		FROM pg_catalog.pg_class c
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = $1
			AND c.relname = ANY($2::text[]);
	`)),
	CreateSimpleMtreeTable: template.Must(template.New("createSimpleMtreeTable").Parse(`
		CREATE TABLE {{.MtreeTable}} (
			node_level integer NOT NULL,
			node_position bigint NOT NULL,
			range_start {{.PkeyType}},
			range_end {{.PkeyType}},
			leaf_hash bytea,
			node_hash bytea,
			dirty boolean DEFAULT false,
			inserts_since_tree_update bigint DEFAULT 0,
			deletes_since_tree_update bigint DEFAULT 0,
			last_modified timestamptz DEFAULT current_timestamp,
			PRIMARY KEY (node_level, node_position)
		)`),
	),
	// The leaf index lets CDC find the leaf of a key with one probe. It has
	// no name of its own: the server picks a free one, so a long tree table
	// name cannot make it too long or collide with another object.
	CreateMtreeLeafIndex: template.Must(template.New("createMtreeLeafIndex").Parse(`
		CREATE INDEX ON {{.MtreeTable}} (range_start, node_position) WHERE node_level = 0
	`)),
	// Returns the schema and the name of each index of the tree table $1
	// besides its primary key.
	ListMtreeLeafIndexes: template.Must(template.New("listMtreeLeafIndexes").Parse(`
		SELECT n.nspname, c.relname
		FROM pg_catalog.pg_index i
			JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
			JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE i.indrelid = $1::regclass AND NOT i.indisprimary
		ORDER BY c.relname
	`)),
	DropMtreeLeafIndex: template.Must(template.New("dropMtreeLeafIndex").Parse(`
		DROP INDEX {{.Index}}
	`)),
	// Returns the position of the first leaf that breaks the order of the
	// leaves, in the order of node_position: each leaf must start where the
	// leaf before it ends and not after its own end, and the last leaf, and
	// only the last leaf, must have no end. The bound columns have the type
	// and the collation of the key columns, so the comparisons follow the
	// order in which the leaves were cut: 1.0 and 1.00 of a numeric key are
	// the same bound, and with a nondeterministic collation two bounds that
	// differ only in bytes are the same bound.
	FindLeafOutOfOrder: template.Must(template.New("findLeafOutOfOrder").Parse(`
		SELECT node_position
		FROM (
			SELECT node_position, range_start, range_end,
				lag(range_end) OVER w AS prev_end,
				lag(node_position) OVER w IS NULL AS is_first,
				lead(node_position) OVER w IS NULL AS is_last
			FROM {{.MtreeTable}}
			WHERE node_level = 0
			WINDOW w AS (ORDER BY node_position)
		) s
		WHERE (NOT is_first AND
				(prev_end IS NULL OR range_start IS DISTINCT FROM prev_end))
			OR (is_last AND range_end IS NOT NULL)
			OR range_start > range_end
		ORDER BY node_position
		LIMIT 1
	`)),
	CreateCompositeType: template.Must(template.New("createCompositeType").Parse(`
		CREATE TYPE {{.CompositeTypeName}} AS (
			{{.KeyTypeColumns}}
		)`),
	),
	DropCompositeType: template.Must(template.New("dropCompositeType").Parse(`
		DROP TYPE IF EXISTS {{.CompositeTypeName}} CASCADE;
	`)),
	CreateCompositeMtreeTable: template.Must(template.New("createCompositeMtreeTable").Parse(`
		CREATE TABLE {{.MtreeTable}} (
			node_level integer NOT NULL,
			node_position bigint NOT NULL,
			range_start {{.CompositeTypeName}},
			range_end {{.CompositeTypeName}},
			leaf_hash bytea,
			node_hash bytea,
			dirty boolean DEFAULT false,
			inserts_since_tree_update bigint DEFAULT 0,
			deletes_since_tree_update bigint DEFAULT 0,
			last_modified timestamptz DEFAULT current_timestamp,
			PRIMARY KEY (node_level, node_position)
		)`),
	),
	CreateXORFunction: template.Must(template.New("createXORFunction").Funcs(aceTemplateFuncs).Parse(`
		CREATE
		OR REPLACE FUNCTION {{aceSchema}}.bytea_xor(a bytea, b bytea) RETURNS bytea AS $$
		DECLARE
			result bytea;
			len int;
		BEGIN
			IF length(a) != length(b) THEN
				RAISE EXCEPTION 'bytea_xor inputs must be same length';
			END IF;
			len := length(a);
			result := a;
			FOR i IN 0..len - 1 LOOP
			result := set_byte(result, i, get_byte(a, i) # get_byte(b, i));
			END LOOP;
			RETURN result;
		END;
		$$ LANGUAGE plpgsql IMMUTABLE STRICT;
	`)),
	EstimateRowCount: template.Must(template.New("estimateRowCount").Parse(`
		SELECT
			(
				CASE
					WHEN s.n_live_tup > 0 THEN s.n_live_tup
					WHEN c.reltuples > 0 THEN c.reltuples
					ELSE pg_relation_size(c.oid) / (8192 * 0.7)
				END
			)::bigint as estimate
		FROM
			pg_class c
			JOIN pg_namespace n ON n.oid = c.relnamespace
			LEFT JOIN pg_stat_user_tables s ON s.schemaname = n.nspname
			AND s.relname = c.relname
		WHERE
			n.nspname = $1
			AND c.relname = $2
	`)),
	UpdateMetadata: template.Must(template.New("updateMetadata").Funcs(aceTemplateFuncs).Parse(`
		INSERT INTO
			{{aceSchema}}.ace_mtree_metadata (
				schema_name,
				table_name,
				total_rows,
				block_size,
				num_blocks,
				is_composite,
				hash_version,
				hash_encoding,
				last_updated,
				table_shape,
				valid_from_lsn,
				state,
				invalid_reason
			)
		VALUES
			(
				$1,
				$2,
				$3,
				$4,
				$5,
				$6,
				$7,
				$8,
				current_timestamp,
				$9::jsonb,
				$10::pg_lsn,
				'valid',
				NULL
			)
		ON CONFLICT (schema_name, table_name) DO
		UPDATE
		SET
			total_rows = EXCLUDED.total_rows,
			block_size = EXCLUDED.block_size,
			num_blocks = EXCLUDED.num_blocks,
			is_composite = EXCLUDED.is_composite,
			hash_version = EXCLUDED.hash_version,
			hash_encoding = EXCLUDED.hash_encoding,
			last_updated = EXCLUDED.last_updated,
			table_shape = EXCLUDED.table_shape,
			valid_from_lsn = EXCLUDED.valid_from_lsn,
			state = EXCLUDED.state,
			invalid_reason = EXCLUDED.invalid_reason
	`)),
	DeleteMetadata: template.Must(template.New("deleteMetadata").Funcs(aceTemplateFuncs).Parse(`
		DELETE FROM {{aceSchema}}.ace_mtree_metadata WHERE schema_name = $1 AND table_name = $2
	`)),
	// The block hash is a multiset hash of the row hashes. The aggregate
	// reads the row hash once for each row.
	TDBlockHashSQL: template.Must(template.New("tdBlockHashSQL").Parse(`
        SELECT encode({{.BlockHashExpr}}, 'hex'), count(*)
        FROM {{.SchemaIdent}}.{{.TableIdent}} AS {{.TableAlias}}
        WHERE {{.WhereClause}}
    `)),
	MtreeLeafHashSQL: template.Must(template.New("mtreeLeafHashSQL").Parse(`
        SELECT {{.BlockHashExpr}}
        FROM {{.SchemaIdent}}.{{.TableIdent}} AS {{.TableAlias}}
        WHERE {{.WhereClause}}
    `)),
	UpdateLeafHashes: template.Must(template.New("updateLeafHashes").Parse(`
		UPDATE
			{{.MtreeTable}} mt
		SET
			leaf_hash = $1,
			node_hash = $1,
			last_modified = current_timestamp
		WHERE
			node_position = $2
			AND mt.node_level = 0
		RETURNING
			mt.node_position
	`)),
	UpdateLeafHashesBatch: template.Must(template.New("updateLeafHashesBatch").Parse(`
		UPDATE
			{{.MtreeTable}} mt
		SET
			leaf_hash = $1,
			node_hash = $1,
			last_modified = current_timestamp
		WHERE
			node_position = $2
			AND mt.node_level = 0
	`)),
	ClearDirtyFlags: template.Must(template.New("clearDirtyFlags").Parse(`
		UPDATE
			{{.MtreeTable}}
		SET
			dirty = false,
			inserts_since_tree_update = 0,
			deletes_since_tree_update = 0,
			last_modified = current_timestamp
		WHERE
			node_level = 0
			AND node_position = ANY($1)
	`)),
	MarkLeavesDirtyByPositions: template.Must(template.New("markLeavesDirtyByPositions").Parse(`
		UPDATE
			{{.MtreeTable}}
		SET
			dirty = true,
			last_modified = current_timestamp
		WHERE
			node_level = 0
			AND node_position = ANY($1)
	`)),
	LockLeaf: template.Must(template.New("lockLeaf").Parse(`
		SELECT
			node_position
		FROM
			{{.MtreeTable}}
		WHERE
			node_level = 0
			AND node_position = $1
		FOR NO KEY UPDATE
	`)),
	SetLeafHashClean: template.Must(template.New("setLeafHashClean").Parse(`
		UPDATE
			{{.MtreeTable}}
		SET
			leaf_hash = $1,
			node_hash = $1,
			dirty = inserts_since_tree_update >= $3,
			last_modified = current_timestamp
		WHERE
			node_level = 0
			AND node_position = $2
	`)),
	BuildParentNodes: template.Must(template.New("buildParentNodes").Funcs(aceTemplateFuncs).Parse(`
		WITH pairs AS (
			SELECT
				node_level,
				node_position / 2 as parent_position,
				array_agg(node_hash ORDER BY node_position) as child_hashes
			FROM
				{{.MtreeTable}}
			WHERE
				node_level = $1
			GROUP BY
				node_level,
				node_position / 2
		),
		inserted AS (
			INSERT INTO
				{{.MtreeTable}} (
					node_level,
					node_position,
					node_hash,
					last_modified
				)
			SELECT
				$1 + 1,
				parent_position,
				CASE
					WHEN array_length(child_hashes, 1) = 1 THEN child_hashes[1]
					ELSE {{aceSchema}}.bytea_xor(child_hashes[1], child_hashes[2])
				END,
				current_timestamp
			FROM
				pairs
			RETURNING
				1
		)
		SELECT
			count(*)
		FROM
			inserted
	`)),
	GetRootNode: template.Must(template.New("getRootNode").Parse(`
		SELECT
			node_position,
			node_hash
		FROM
			{{.MtreeTable}}
		WHERE
			node_level = (
				SELECT
					MAX(node_level)
				FROM
					{{.MtreeTable}}
			)
	`)),
	GetNodeChildren: template.Must(template.New("getNodeChildren").Parse(`
		SELECT
			node_level,
			node_position,
			node_hash
		FROM
			{{.MtreeTable}}
		WHERE
			node_level = $1 - 1
			AND node_position / 2 = $2
		ORDER BY
			node_position
	`)),
	GetLeafRanges: template.Must(template.New("getLeafRanges").Parse(`
		SELECT
			node_position,
			range_start,
			range_end
		FROM
			{{.MtreeTable}}
		WHERE
			node_level = 0
			AND node_position = ANY($1)
		ORDER BY
			node_position
	`)),
	GetLeafRangesExpanded: template.Must(template.New("getLeafRangesExpanded").Parse(`
		SELECT
			node_position,
			{{.StartAttrs}},
			{{.EndAttrs}}
		FROM
			{{.MtreeTable}}
		WHERE
			node_level = 0
			AND node_position = ANY($1)
		ORDER BY
			node_position
	`)),
	GetRowCountEstimate: template.Must(template.New("getRowCountEstimate").Funcs(aceTemplateFuncs).Parse(`
		SELECT
			total_rows
		FROM
			{{aceSchema}}.ace_mtree_metadata
		WHERE
			schema_name = $1
			AND table_name = $2
	`)),
	DeleteParentNodes: template.Must(template.New("deleteParentNodes").Parse(`
		DELETE FROM
			{{.MtreeTable}}
		WHERE
			node_level > 0
	`)),
	GetMaxNodePosition: template.Must(template.New("getMaxNodePosition").Parse(`
		SELECT
			MAX(node_position) + 1
		FROM
			{{.MtreeTable}}
		WHERE
			node_level = 0
	`)),
	UpdateNodePositionsTemp: template.Must(template.New("updateNodePositionsTemp").Parse(`
		UPDATE
			{{.MtreeTable}}
		SET
			node_position = node_position + $1
		WHERE
			node_level = 0
			AND node_position > $2
	`)),
	DeleteBlock: template.Must(template.New("deleteBlock").Parse(`
		DELETE FROM
			{{.MtreeTable}}
		WHERE
			node_level = 0
			AND node_position = $1
	`)),
	UpdateNodePositionsSequential: template.Must(template.New("updateNodePositionsSequential").Parse(`
		UPDATE
			{{.MtreeTable}}
		SET
			node_position = pos_seq
		FROM
			(
				SELECT
					node_position,
					row_number() OVER (
						ORDER BY
							node_position
					) + $1 as pos_seq
				FROM
					{{.MtreeTable}}
				WHERE
					node_level = 0
					AND node_position > $2
			) as seq
		WHERE
			{{.MtreeTable}}.node_position = seq.node_position
			AND node_level = 0
	`)),
	// Row counts of leaf blocks. The first leaf (node_position = 0) also owns
	// the keys under its range_start, see FirstBlockPosition. A separate
	// subquery counts them. An OR in the join condition would do the same, but
	// for a simple key it would stop the index scan on the lower bound of
	// every block. range_end is exclusive, as in BlockHashSQL, so a row on the
	// bound between two leaves is counted once. A composite key is cast to the
	// key type of the tree before it is compared with a bound: a record
	// comparison needs the same type in each pair of fields, and a key column
	// of a domain type is a field of the base type in the key type.
	FindBlocksToMerge: template.Must(template.New("findBlocksToMerge").Parse(`
		WITH BlockCounts AS (
			SELECT
				t1.node_position,
				t1.range_start,
				t1.range_end,
				COUNT(t2.*)
				+ CASE WHEN t1.node_position = 0 THEN (
					SELECT count(*) FROM {{.SchemaIdent}}.{{.TableIdent}} t3
					WHERE {{if .SimplePrimaryKey}}t3.{{index .Key 0}} < t1.range_start{{else}}ROW({{- range $i, $k := .Key}}{{if $i}}, {{end}}t3.{{$k}}{{end}})::{{.KeyType}} < t1.range_start{{end}}
				) ELSE 0 END AS actual_rows
			FROM {{.MtreeTable}} t1
			LEFT JOIN {{.SchemaIdent}}.{{.TableIdent}} t2 ON
				{{if .SimplePrimaryKey}}
					t2.{{index .Key 0}} >= t1.range_start AND (t2.{{index .Key 0}} < t1.range_end OR t1.range_end IS NULL)
				{{else}}
					ROW({{- range $i, $k := .Key}}{{if $i}}, {{end}}t2.{{$k}}{{end}})::{{.KeyType}} >= t1.range_start AND (ROW({{- range $i, $k := .Key}}{{if $i}}, {{end}}t2.{{$k}}{{end}})::{{.KeyType}} < t1.range_end OR t1.range_end IS NULL)
				{{end}}
			WHERE t1.node_level = 0
			{{if .UsePositionFilter}} AND t1.node_position = ANY({{.PositionPlaceholder}}){{end}}
			GROUP BY t1.node_position, t1.range_start, t1.range_end
		)
		SELECT node_position, range_start, range_end
		FROM BlockCounts
		WHERE actual_rows < {{.MergeValPlaceholder}}
		ORDER BY node_position;
	`)),

	// Counts the first leaf as FindBlocksToMerge does.
	FindBlocksToMergeExpanded: template.Must(template.New("findBlocksToMergeExpanded").Parse(`
		WITH BlockCounts AS (
			SELECT
				t1.node_position,
				COUNT(t2.*)
				+ CASE WHEN t1.node_position = 0 THEN (
					SELECT count(*) FROM {{.SchemaIdent}}.{{.TableIdent}} t3
					WHERE ROW({{- range $i, $k := .Key}}{{if $i}}, {{end}}t3.{{$k}}{{end}})::{{.KeyType}} < t1.range_start
				) ELSE 0 END AS actual_rows
			FROM {{.MtreeTable}} t1
			LEFT JOIN {{.SchemaIdent}}.{{.TableIdent}} t2 ON
				ROW({{- range $i, $k := .Key}}{{if $i}}, {{end}}t2.{{$k}}{{end}})::{{.KeyType}} >= t1.range_start AND (ROW({{- range $i, $k := .Key}}{{if $i}}, {{end}}t2.{{$k}}{{end}})::{{.KeyType}} < t1.range_end OR t1.range_end IS NULL)
			WHERE t1.node_level = 0
			{{if .UsePositionFilter}} AND t1.node_position = ANY({{.PositionPlaceholder}}){{end}}
			GROUP BY t1.node_position, t1.range_start
		)
		SELECT t1.node_position,
			{{.StartAttrs}},
			{{.EndAttrs}}
		FROM {{.MtreeTable}} t1
		JOIN BlockCounts bc ON bc.node_position = t1.node_position
		WHERE bc.actual_rows < {{.MergeValPlaceholder}}
		ORDER BY t1.node_position;
	`)),
	GetBlockSizeFromMetadata: template.Must(template.New("getBlockSizeFromMetadata").Funcs(aceTemplateFuncs).Parse(`
		SELECT
			block_size
		FROM
			{{aceSchema}}.ace_mtree_metadata
		WHERE
			schema_name = $1
			AND table_name = $2
	`)),
	GetMaxNodeLevel: template.Must(template.New("getMaxNodeLevel").Parse(`
		SELECT
			MAX(node_level)
		FROM
			{{.MtreeTable}}
	`)),
	CompareBlocksSQL: template.Must(template.New("compareBlocksSQL").Parse(`
		SELECT
			*
		FROM
			{{.TableName}}
		WHERE
			{{.WhereClause}}
	`)),
	// The comment of the schema of ACE, or no row if the schema does not
	// exist. $1 is the schema name.
	GetAceSchemaComment: template.Must(template.New("getAceSchemaComment").Parse(`
		SELECT pg_catalog.obj_description(n.oid, 'pg_namespace')
		FROM pg_catalog.pg_namespace n
		WHERE n.nspname = $1
	`)),
	ListCDCNames: template.Must(template.New("listCDCNames").Parse(`
		SELECT coalesce(publication_name, ''), coalesce(slot_name, '')
		FROM {{.Schema}}.ace_cdc_metadata
		ORDER BY publication_name
	`)),
	// With CASCADE: only a schema that mtree init created and marked is
	// dropped, and every object in it belongs to ACE.
	DropAceSchema: template.Must(template.New("dropAceSchema").Parse(`
		DROP SCHEMA IF EXISTS {{.Schema}} CASCADE
	`)),
	DropMetadataTable: template.Must(template.New("dropMetadataTable").Funcs(aceTemplateFuncs).Parse(`
		DROP TABLE IF EXISTS {{aceSchema}}.ace_mtree_metadata CASCADE
	`)),
	DropMtreeTable: template.Must(template.New("dropMtreeTable").Parse(`
		DROP TABLE IF EXISTS {{.MtreeTable}} CASCADE
	`)),
	// Counts the first leaf as FindBlocksToMerge does.
	GetBlockWithCount: template.Must(template.New("getBlockWithCount").Parse(`
		SELECT t1.node_position, t1.range_start, t1.range_end,
			COUNT(t2.*)
			+ CASE WHEN t1.node_position = 0 THEN (
				SELECT count(*) FROM {{.SchemaIdent}}.{{.TableIdent}} t3
				WHERE {{if .IsComposite}}ROW({{- range $i, $k := .Key}}{{if $i}}, {{end}}t3.{{$k}}{{end}})::{{.KeyType}} < t1.range_start{{else}}t3.{{index .Key 0}} < t1.range_start{{end}}
			) ELSE 0 END
		FROM {{.MtreeTable}} t1
		LEFT JOIN {{.SchemaIdent}}.{{.TableIdent}} t2 ON
			{{if .IsComposite}}
				ROW({{- range $i, $k := .Key}}{{if $i}}, {{end}}t2.{{$k}}{{end}})::{{.KeyType}} >= t1.range_start AND (ROW({{- range $i, $k := .Key}}{{if $i}}, {{end}}t2.{{$k}}{{end}})::{{.KeyType}} < t1.range_end OR t1.range_end IS NULL)
			{{else}}
				t2.{{index .Key 0}} >= t1.range_start AND (t2.{{index .Key 0}} < t1.range_end OR t1.range_end IS NULL)
			{{end}}
		WHERE t1.node_position = $1 AND t1.node_level = 0
		GROUP BY t1.node_position, t1.range_start, t1.range_end
	`)),

	// Counts the first leaf as FindBlocksToMerge does.
	GetBlockWithCountExpanded: template.Must(template.New("getBlockWithCountExpanded").Parse(`
		SELECT t1.node_position,
			{{.StartAttrs}},
			{{.EndAttrs}},
			COUNT(t2.*)
			+ CASE WHEN t1.node_position = 0 THEN (
				SELECT count(*) FROM {{.SchemaIdent}}.{{.TableIdent}} t3
				WHERE ROW({{- range $i, $k := .Key}}{{if $i}}, {{end}}t3.{{$k}}{{end}})::{{.KeyType}} < t1.range_start
			) ELSE 0 END
		FROM {{.MtreeTable}} t1
		LEFT JOIN {{.SchemaIdent}}.{{.TableIdent}} t2 ON
			ROW({{- range $i, $k := .Key}}{{if $i}}, {{end}}t2.{{$k}}{{end}})::{{.KeyType}} >= t1.range_start AND (ROW({{- range $i, $k := .Key}}{{if $i}}, {{end}}t2.{{$k}}{{end}})::{{.KeyType}} < t1.range_end OR t1.range_end IS NULL)
		WHERE t1.node_position = $1 AND t1.node_level = 0
		GROUP BY t1.node_position, t1.range_start, t1.range_end
	`)),

	// Two leaves can share a range_start, for example when a ranges file gives
	// them. The old position breaks the tie, so the first leaf keeps position 0.
	ResetPositionsByStartFromTemp: template.Must(template.New("resetPositionsByStartFromTemp").Parse(`
		WITH seq AS (
			SELECT node_position,
				   row_number() OVER (ORDER BY range_start, node_position) - 1 AS pos_seq
			FROM {{.MtreeTable}}
			WHERE node_level = 0 AND node_position >= $1
		)
		UPDATE {{.MtreeTable}} mt
		SET node_position = s.pos_seq
		FROM seq s
		WHERE mt.node_level = 0 AND mt.node_position = s.node_position
`)),

	UpdateNodePosition: template.Must(template.New("updateNodePosition").Parse(`
		UPDATE {{.MtreeTable}}
		SET node_position = $1
		WHERE node_position = $2
	`)),
	GetDirtyAndNewBlocksExpanded: template.Must(template.New("getDirtyAndNewBlocksExpanded").Parse(`
			SELECT
				node_position,
				{{.StartAttrs}},
				{{.EndAttrs}}
			FROM
				{{.MtreeTable}}
			WHERE
				node_level = 0
				AND (
					dirty = true
					OR leaf_hash IS NULL
				)
			ORDER BY
				node_position
		`)),
	GetLeavesByPositionsExpanded: template.Must(template.New("getLeavesByPositionsExpanded").Parse(`
			SELECT
				node_position,
				{{.StartAttrs}},
				{{.EndAttrs}}
			FROM
				{{.MtreeTable}}
			WHERE
				node_level = 0
				AND node_position = ANY($1)
			ORDER BY
				node_position
		`)),
	FindBlocksToSplitExpanded: template.Must(template.New("findBlocksToSplitExpanded").Parse(`
			SELECT
				node_position,
				{{.StartAttrs}},
				{{.EndAttrs}}
			FROM
				{{.MtreeTable}}
			WHERE
				node_level = 0
				AND inserts_since_tree_update >= $1
				AND node_position = ANY($2)
		`)),
	GetBulkSplitPoints: template.Must(template.New("getBulkSplitPoints").Parse(`
		WITH numbered AS (
			SELECT
				{{.PkeyColsStr}},
				row_number() OVER (ORDER BY {{.PkeyColsStr}}) AS rn
			FROM
				{{.SchemaIdent}}.{{.TableIdent}}
			{{if .WhereClause}}WHERE {{.WhereClause}}{{end}}
		)
		SELECT
			{{.PkeyColsStr}}
		FROM
			numbered
		WHERE
			(rn - 1) % {{.BlockSizePlaceholder}} = 0 AND rn > 1
		ORDER BY
			{{.PkeyColsStr}}
	`)),
	UpdateAllLeafNodePositionsToTemp: template.Must(template.New("updateAllLeafNodePositionsToTemp").Parse(`
		UPDATE {{.MtreeTable}} SET node_position = node_position + $1 WHERE node_level = 0
	`)),
	// The schema of ACE, marked with a comment, without privileges for
	// PUBLIC. Privileges that default privileges give to other roles are
	// revoked one role at a time after it.
	CreateAceSchema: template.Must(template.New("createAceSchema").Funcs(aceTemplateFuncs).Parse(`
		CREATE SCHEMA {{.Schema}};
		COMMENT ON SCHEMA {{.Schema}} IS '{{aceSchemaComment}}';
		REVOKE ALL ON SCHEMA {{.Schema}} FROM PUBLIC;
	`)),
	// Roles other than the owner with a privilege on the schema of ACE. $1
	// is the schema name.
	ListAceSchemaGrantees: template.Must(template.New("listAceSchemaGrantees").Parse(`
		SELECT DISTINCT r.rolname
		FROM pg_catalog.pg_namespace n
			CROSS JOIN LATERAL pg_catalog.aclexplode(n.nspacl) a
			JOIN pg_catalog.pg_roles r ON r.oid = a.grantee
		WHERE n.nspname = $1 AND a.grantee <> n.nspowner
		ORDER BY 1
	`)),
	RevokeAceSchema: template.Must(template.New("revokeAceSchema").Parse(`
		REVOKE ALL ON SCHEMA {{.Schema}} FROM {{.Role}}
	`)),
	GetSpockOriginLSNForNode: template.Must(template.New("getSpockOriginLSNForNode").Parse(`
		SELECT ros.remote_lsn::text
		FROM pg_catalog.pg_replication_origin_status ros
		JOIN pg_catalog.pg_replication_origin ro ON ro.roident = ros.local_id
		JOIN spock.subscription s ON ro.roname LIKE '%' || s.sub_name
		JOIN spock.node o ON o.node_id = s.sub_origin
		WHERE o.node_name = $1
			AND ros.remote_lsn IS NOT NULL
		LIMIT 1
	`)),
	GetSpockSlotLSNForNode: template.Must(template.New("getSpockSlotLSNForNode").Parse(`
		SELECT rs.confirmed_flush_lsn::text
		FROM pg_catalog.pg_replication_slots rs
		JOIN spock.subscription s ON rs.slot_name = s.sub_slot_name
		JOIN spock.node o ON o.node_id = s.sub_origin
		WHERE o.node_name = $1
			AND rs.confirmed_flush_lsn IS NOT NULL
		ORDER BY rs.confirmed_flush_lsn DESC
		LIMIT 1
	`)),
	// True when the metadata table has the columns of this ACE:
	// hash_version without a default, hash_encoding, and the columns of
	// the tree state. A table of an earlier release lacks one of them or
	// has a default on hash_version.
	// $1 is the qualified name of the table; the cast to regclass fails
	// with 42P01 or 3F000 when the table or its schema does not exist.
	MetadataTableCurrent: template.Must(template.New("metadataTableCurrent").Parse(`
		SELECT count(*) = 6
		FROM pg_catalog.pg_attribute a
		WHERE
			a.attrelid = $1::pg_catalog.regclass
			AND NOT a.attisdropped
			AND ((a.attname = 'hash_version' AND NOT a.atthasdef)
				OR a.attname IN ('hash_encoding', 'table_shape',
					'valid_from_lsn', 'state', 'invalid_reason'))
	`)),
	GetHashVersion: template.Must(template.New("getHashVersion").Funcs(aceTemplateFuncs).Parse(`
		SELECT hash_version FROM {{aceSchema}}.ace_mtree_metadata
		WHERE schema_name = $1 AND table_name = $2
	`)),
	GetHashEncoding: template.Must(template.New("getHashEncoding").Funcs(aceTemplateFuncs).Parse(`
		SELECT COALESCE(
			(SELECT hash_encoding FROM {{aceSchema}}.ace_mtree_metadata
			 WHERE schema_name = $1 AND table_name = $2),
			''
		)
	`)),
	// One row per live column in attnum order. key_position is the place of
	// the column in the primary key, from 1, or NULL. key_deferrable is the
	// same in every row: whether the primary key is DEFERRABLE, or NULL
	// without a primary key.
	GetTableShapeColumns: template.Must(template.New("getTableShapeColumns").Parse(`
		SELECT
			a.attname,
			a.attnum,
			a.atttypid,
			a.atttypmod,
			pg_catalog.format_type(a.atttypid, a.atttypmod),
			a.attcollation,
			a.attgenerated::text,
			k.ord AS key_position,
			c.relfilenode,
			con.condeferrable AS key_deferrable
		FROM pg_catalog.pg_attribute a
		JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		LEFT JOIN pg_catalog.pg_constraint con
			ON con.conrelid = c.oid AND con.contype = 'p'
		LEFT JOIN LATERAL unnest(con.conkey) WITH ORDINALITY AS k(attnum, ord)
			ON k.attnum = a.attnum
		WHERE n.nspname = $1
			AND c.relname = $2
			AND a.attnum > 0
			AND NOT a.attisdropped
		ORDER BY a.attnum
	`)),
	GetTreeState: template.Must(template.New("getTreeState").Funcs(aceTemplateFuncs).Parse(`
		SELECT
			table_shape::text,
			valid_from_lsn::text,
			state,
			invalid_reason
		FROM {{aceSchema}}.ace_mtree_metadata
		WHERE schema_name = $1 AND table_name = $2
	`)),
	SetTreeInvalid: template.Must(template.New("setTreeInvalid").Funcs(aceTemplateFuncs).Parse(`
		UPDATE {{aceSchema}}.ace_mtree_metadata
		SET state = $1, invalid_reason = $2
		WHERE schema_name = $3 AND table_name = $4
	`)),
	UpdateTreeShape: template.Must(template.New("updateTreeShape").Funcs(aceTemplateFuncs).Parse(`
		UPDATE {{aceSchema}}.ace_mtree_metadata
		SET table_shape = $1::jsonb
		WHERE schema_name = $2 AND table_name = $3
	`)),
	MarkAllLeavesDirty: template.Must(template.New("markAllLeavesDirty").Parse(`
		UPDATE {{.MtreeTable}}
		SET dirty = true
		WHERE node_level = 0
	`)),
	UpdateHashVersion: template.Must(template.New("updateHashVersion").Funcs(aceTemplateFuncs).Parse(`
		UPDATE {{aceSchema}}.ace_mtree_metadata
		SET hash_version = $1, hash_encoding = $4, last_updated = current_timestamp
		WHERE schema_name = $2 AND table_name = $3
	`)),
	GetNativeOriginLSNForNode: template.Must(template.New("getNativeOriginLSNForNode").Parse(`
		SELECT ros.remote_lsn::text
		FROM pg_catalog.pg_replication_origin_status ros
		JOIN pg_catalog.pg_replication_origin ro ON ro.roident = ros.local_id
		JOIN pg_catalog.pg_subscription s ON ro.roname LIKE 'pg_%' || s.oid::text
		WHERE s.subname ~ ('\m' || $1 || '\M')
			AND ros.remote_lsn IS NOT NULL
		LIMIT 1
	`)),
	GetNativeSlotLSNForNode: template.Must(template.New("getNativeSlotLSNForNode").Parse(`
		SELECT rs.confirmed_flush_lsn::text
		FROM pg_catalog.pg_replication_slots rs
		JOIN pg_catalog.pg_subscription s ON rs.slot_name = s.subslotname
		WHERE s.subname ~ ('\m' || $1 || '\M')
			AND rs.confirmed_flush_lsn IS NOT NULL
		ORDER BY rs.confirmed_flush_lsn DESC
		LIMIT 1
	`)),
	GetReplicationOriginNames: template.Must(template.New("getReplicationOriginNames").Parse(`
		SELECT roident::text, roname FROM pg_replication_origin;
	`)),
	// GetNativeNodeOriginNames maps pg_replication_origin entries to their
	// corresponding pg_subscription names. This provides the native PG
	// equivalent of GetSpockNodeNames — mapping origin IDs (used by
	// pg_xact_commit_timestamp_origin) to human-readable node identifiers.
	GetNativeNodeOriginNames: template.Must(template.New("getNativeNodeOriginNames").Parse(`
		SELECT ro.roident::text, s.subname
		FROM pg_catalog.pg_replication_origin ro
		JOIN pg_catalog.pg_subscription s ON ro.roname = 'pg_' || s.oid::text
	`)),
	GetReplicationOriginByName: template.Must(template.New("getReplicationOriginByName").Parse(`
		SELECT roident FROM pg_replication_origin WHERE roname = $1
	`)),
	CreateReplicationOrigin: template.Must(template.New("createReplicationOrigin").Parse(`
		SELECT pg_replication_origin_create($1)
	`)),
	SetupReplicationOriginSession: template.Must(template.New("setupReplicationOriginSession").Parse(`
		SELECT pg_replication_origin_session_setup($1)
	`)),
	ResetReplicationOriginSession: template.Must(template.New("resetReplicationOriginSession").Parse(`
		SELECT pg_replication_origin_session_reset()
	`)),
	SetupReplicationOriginXact: template.Must(template.New("setupReplicationOriginXact").Parse(`
		SELECT pg_replication_origin_xact_setup($1, $2)
	`)),
	ResetReplicationOriginXact: template.Must(template.New("resetReplicationOriginXact").Parse(`
		SELECT pg_replication_origin_xact_reset()
	`)),

	// CurrentWalInsertLSN returns pg_current_wal_insert_lsn() as text. Used
	// at MtreeInit time, just after CREATE PUBLICATION, as the lower bound
	// for any future replication start LSN. The slot's consistent point is
	// guaranteed to be >= this value because the slot is created after this
	// transaction commits.
	CurrentWalInsertLSN: template.Must(template.New("currentWalInsertLSN").Parse(`
		SELECT pg_current_wal_insert_lsn()::text
	`)),
}
