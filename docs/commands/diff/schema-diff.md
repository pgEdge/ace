# schema-diff

Compares schemas across nodes. By default, runs `table-diff` on every table.
Alternatively, `--ddl-only` compares only object presence (tables, views, functions, indexes).
A third mode, `--compare=structure`, checks the actual definition of each common
table instead of its data or its mere presence.

**Usage**

```
./ace schema-diff [flags] [cluster_name] <schema_name>
```

**Arguments**

- `[cluster_name]` — Optional; overrides `default_cluster`.
- `<schema_name>` — Schema name.

**Flags**

| Flag | Alias | Description | Default |
|------|-------|-------------|---------|
| `--dbname` | `-d` | Database name |  |
| `--nodes` | `-n` | Nodes to include (comma or `all`) | `all` |
| `--compare <data\|structure>` |  | What to compare: `data` (default, per-table data diff) or `structure` (compares table definitions instead of data; see below). |
| `--skip-tables` | `-T` | Comma list of tables to exclude, in every mode. An excluded table and its indexes are not compared and not reported as missing. |  |
| `--skip-file` | `-s` | File with list of tables to exclude, in the same way as `--skip-tables`. |  |
| `--block-size <int>` | `-b` | Rows per block when diffing tables. Default `10000`. |
| `--concurrency-factor <float>` | `-c` | CPU ratio for the comparison of the blocks that differ (0.0–4.0); the number of hash workers comes from `--max-connections`. Default `0.5`. |
| `--compare-unit-size <int>` | `-u` | Deprecated: no longer used. ACE accepts it and writes a warning. |
| `--output <none\|json\|html>` | `-o` | The report to write next to the result directory of each table: `none`, `json` or `html`. Default `none`. With `--compare=structure`, `json` prints the findings as JSON and `html` is refused (see below). |
| `--slicer <auto\|cutter\|sample>` |  | How to cut each table into blocks; see `table-diff`. | `table_diff.slicer`, or `auto` |
| `--table-filter <WHERE>` | `-F` | Optional SQL `WHERE` clause applied to every table on every node before hashing. A table that does not have a column of the clause cannot be compared. |  |
| `--override-block-size` | `-B` | Allow block sizes outside `ace.yaml` guardrails. |
| `--block-timeout <int>` |  | Time limit in seconds for one query on one block of a table. `0` means no limit. | `table_diff.block_timeout`, or `60` |
| `--run-timeout <int>` |  | Time limit in seconds for the diff of each table, counted for each table on its own. `0` means no limit. | `table_diff.run_timeout`, or `0` |
| `--ddl-only` | `-L` | Compare object sets only (no per-table diff) | `false` |
| `--quiet` | `-q` | Log only warnings and errors, and show no progress bar | `false` |
| `--debug` | `-v` | Debug logging | `false` |
| `--schedule` | `-S` | Run the schema diff repeatedly on a timer (requires `--every`). Not compatible with `--ddl-only` or `--compare=structure`. |
| `--every <duration>` | `-e` | Go duration string (for example, `24h`). Used with `--schedule`. |

**Example**

```sh
./ace schema-diff --dbname=mydatabase my-cluster public
```

When `--ddl-only` is **not** set, every qualifying table invokes `table-diff` using the same block size, concurrency factor, output format, and override settings supplied here, so you get consistent behaviour between standalone and schema-driven comparisons.

`schema-diff` needs at least two selected nodes in every mode. When the node list selects fewer, for example `--nodes all` on a cluster with one active node, the command fails before it connects to any node.

### Partitioned tables and inheritance

The data mode compares the tables that store rows, by their names. A partitioned table of the schema stands for all its partitions, and a table with child tables for itself and all its descendants, also when they are in another schema. See [table-diff](table-diff.md#partitioned-tables-and-inheritance) for the rules.

`--skip-tables` and `--skip-file` use the same rule: the name of a partitioned table excludes all its partitions, and the name of a table with child tables excludes the table and all its descendants. To exclude one partition, use its name.

In the modes `--ddl-only` and `--compare=structure`, a partitioned table is an object of its own, and a name in `--skip-tables` or `--skip-file` excludes only the table with this name.

### Scheduling runs

Use `--schedule --every=<duration>` to keep a schema comparison running on a loop. This mode is only supported when ACE can run per-table diffs (omit `--ddl-only` and `--compare=structure`):

```sh
./ace schema-diff --schedule --every=24h --dbname=mydatabase my-cluster public
```

ACE performs the first comparison immediately, then waits for the given interval before repeating. Stop the process to end the loop.

### Structure mode (`--compare=structure`)

```sh
./ace schema-diff --compare=structure --dbname=mydatabase my-cluster public
```

This mode does not read table data. It reads the real table definition on
each node — columns, replica identity key, constraints, partition bounds, and
every domain, range, composite, and enum type a column uses — and compares
them directly. It is a fast check. Run it before the data diff (which is much
slower), or use it alone to check that the schema DDL is still the same on
every node.

**What is compared:** column type, `NOT NULL`, identity, generated, storage
options, default, and collation; the replica identity key and its operator
classes; `PRIMARY KEY`, `UNIQUE`, `CHECK`, `FOREIGN KEY`, and `EXCLUDE`
constraints; partition bound and partition key; and the full definition of
every domain, range, composite, and enum type used by a compared column, not
just its name. It also compares the two databases' collation settings,
because a mismatch there changes how the same text sorts and compares on
each node.

**What is not compared:** non-constraint indexes, triggers, rules, sequences,
views, materialized views, storage parameters, column order, comments, and
ACLs. A skipped view is named in a log line, not left out silently.

Types are matched by name and definition, never by OID. Two nodes created by
separate `initdb` runs give different OIDs to the same user-defined type, so
matching by OID would either miss a real difference or report one that does
not exist.

Values that depend on the history of each node are not compared either. The
attributes of a composite type are matched by name, and their order is
compared, but their numbers in `pg_attribute` are not: `DROP ATTRIBUTE` leaves
a gap in the numbers, and a dump and restore of the same type has no gap. In
the column options, the `pg_attver` key that the server adds by itself is not
compared: its value comes from the WAL position of each node. An array type is
named by its element type, such as `mood[]`, because the server chooses the
name of an array type by itself. In a column default, a sequence that the
column owns, as `serial` creates it, is shown as `<owned sequence>`: its name
can differ between nodes, for example after a table rename. A sequence that the
column does not own keeps its name in the default.

**Findings and exit code.** Each difference found gets one of five ranks. The
process exits with the code of the single worst rank found in the whole run:

| Exit code | Rank | Meaning |
|---|---|---|
| `0` | (none) | The schemas are identical, or both agree that the schema is empty. |
| `16` | `cosmetic` | Does not change the shape of the data. This mode does not produce this rank today. |
| `32` | `equivalent-differing` | The same values fit on both sides, but are stored or handled differently — for example, a different collation on the same type. |
| `48` | `narrowed` | One side accepts a strict subset of the values the other side accepts — for example, `int4` vs `int8`, or a stricter `CHECK`. The report names the narrow side. |
| `64` | `incompatible` | Neither side's set of values contains the other's, or the object exists on only one node. |

A table missing on some nodes is reported first, on its own, before the
per-table findings. It also counts toward the `64` exit code.

**Getting a JSON report.** Pass `--output=json` to get a structured report
(schema name, node names, missing tables, and each finding) instead of the
plain-text report shown above. Without `--output`, or with `--output=none`,
the command prints text.

**Not yet supported with this mode:**

- `--schedule`: rejected with a clear error. Use a loop around the command
  instead, or use `--compare=data`, which does support scheduling.
- `--output=html`: rejected, since this mode has no per-table diff files
  to turn into HTML, only a list of findings.
