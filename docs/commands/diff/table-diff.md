# table-diff

This command compares the data in the specified table across nodes in a cluster and generates a diff report if any inconsistencies are found. 

## Syntax

```
./ace table-diff <cluster_name> <schema.table_name> [options]
```

- `cluster_name`: The name of the pgEdge cluster in which the table resides.
- `schema.table_name`: The schema‑qualified name of the table to compare across nodes. For a partitioned table or a table with child tables, see [Partitioned tables and inheritance](#partitioned-tables-and-inheritance).

## Options

| Option | Alias | Description |
|---|---|---|
| `--dbname <name>` | `-d` | Database name. Defaults to the first DB in the cluster config. |
| `--block-size <int>` | `-b` | Rows processed per comparison block. Default `10000`. Honours `ace.yaml` limits unless `--override-block-size` is set. |
| `--concurrency-factor <float>` | `-c` | CPU ratio for the comparison of the blocks that differ (0.0–4.0, e.g. 0.5 uses half of available CPUs); the number of hash workers comes from `--max-connections`. Default `0.5`. |
| `--compare-unit-size <int>` | `-u` | Deprecated: no longer used. ACE accepts it and writes a warning. |
| `--output <none\|json\|html>` | `-o` | The report to write next to the result directory: `none` writes no report, `json` the JSON report, `html` the HTML report. Default `none`. A diff that finds differences always writes the result directory, and a report can be built from it later with [diff-report](diff-report.md); a diff that finds none writes nothing. |
| `--max-diff-rows <int>` |  | Approximate limit of the differing rows of all node pairs together; a diff that reaches it stops looking for more. Default `0`, which means `table_diff.max_diff_rows` from `ace.yaml`, or no limit when that is not set either. |
| `--max-html-rows <int>` |  | Maximum number of rows for each node pair in the HTML report. Default `0`, which means `table_diff.max_html_rows` from `ace.yaml`, or `10000` when that is not set either. There is no setting for "no limit"; set a large number instead. The result directory and the JSON report contain every row that the diff collected. When `max_diff_rows` stops the diff before every block is compared, the summary of the report has `diff_row_limit_reached`, and more differences may exist. |
| `--max-html-value-length <int>` |  | The number of characters of a value that the HTML report shows; a longer value is cut at the right side. Key values are never cut. Default `0`, which means `table_diff.max_html_value_length` from `ace.yaml`, or `1024`. |
| `--nodes <list>` | `-n` | Comma-separated node list or `all`. ACE compares every pair of the selected nodes, so the number of comparisons grows faster than the number of nodes: 3 pairs for three nodes, 10 for five. |
| `--table-filter <WHERE>` | `-F` | Optional SQL `WHERE` clause applied on every node before hashing. |
| `--against-origin <node>` |  | Limit the diff to rows whose `node_origin` matches this Spock node id or name (useful for failed-node recovery). |
| `--until <timestamp>` |  | Optional commit timestamp fence (RFC3339) applied with `--against-origin` and `--table-filter`; excludes newer rows. |
| `--max-connections <int>` | `-M` | Number of connections that ACE opens to each node for one `table-diff` task. A value that you set, here or in the `max_connections` section of `ace.yaml`, is a strict limit for the whole task. `0` takes the value from `ace.yaml`; if it sets none, ACE opens 8 connections for cutting and hashing, and comparing the blocks that differ can use more (see [Connections per node](../../configuration.md#connections-per-node)). Default: `0`. |
| `--block-timeout <int>` |  | Time limit in seconds for one query on one block: the hash of a block, or a key query or a row read of a block that differs. The sample query of `--slicer` is under this limit too; the cutter is not. When a query hits the limit, ACE cancels it on the server and the diff fails with an error that names the node and the range. `0` means no limit. Default: `table_diff.block_timeout` from `ace.yaml`, or `60`. |
| `--run-timeout <int>` |  | Time limit in seconds for the whole diff. When it is reached, ACE cancels all its queries on all nodes and the diff fails. `0` means no limit. Default: `table_diff.run_timeout` from `ace.yaml`, or `0`. |
| `--slicer <auto\|cutter\|sample>` |  | How to cut the table into blocks on the anchor node: `cutter` (exact blocks from the primary-key index; slow when many pages of the table are not all-visible), `sample` (block bounds from a `TABLESAMPLE SYSTEM` sample of about 10 keys per block, so the share of pages depends on `--block-size`: 0.1% for the default `10000`, 1% for `1000`; blocks are about `--block-size` rows only when the key does not follow the physical row order), or `auto` (ACE chooses from `pg_stats` and the visibility map, and takes the cutter if the sample shows that rows with near keys share heap pages). The result of the diff does not depend on it. `sample` cannot be used with `--table-filter`, `--against-origin` or `--until`. Default: `table_diff.slicer` from `ace.yaml`, or `auto`. |
| `--override-block-size` | `-B` | Skip block-size safety checks defined in `ace.yaml`. |
| `--quiet` | `-q` | Suppress progress output. Results still write to the diff file. |
| `--debug` | `-v` | Enable verbose logging. |
| `--schedule` | `-S` | Run the diff repeatedly on a timer (requires `--every`). |
| `--every <duration>` | `-e` | Go duration string (for example, `15m`, `1h30m`). Used with `--schedule`. |

## Example

Compare a table across all nodes and write the result directory `<schema>_<table>_diffs-<timestamp>/` (add `--output json` or `--output html` to write a report with the same name next to it):

```sh
./ace table-diff acctg public.customers_large
```

## Sample Output (with differences)

```
2025/07/22 12:03:51 INFO Cluster acctg exists
2025/07/22 12:03:51 INFO Connections successful to nodes in cluster
2025/07/22 12:03:51 INFO Table public.customers_large is comparable across nodes
2025/07/22 12:03:51 INFO table-diff: 8 connections to node n1
2025/07/22 12:03:51 INFO table-diff: 8 connections to node n2
2025/07/22 12:03:51 INFO table-diff: 8 connections to node n3
2025/07/22 12:03:51 INFO Using 16 CPUs, up to 8 comparison tasks at the same time
Hashing initial ranges: 171 / 177 [=======================================================================>---] 1s | 0s
Analysing mismatches: 2 / 2 [=================================================================================] 0s | done
2025/07/22 12:03:53 INFO Table diff comparison completed for public.customers_large
2025/07/22 12:03:53 WARN ✘ TABLES DO NOT MATCH
2025/07/22 12:03:53 WARN Found 99 differences between n1/n2
2025/07/22 12:03:53 WARN Found 99 differences between n2/n3
2025/07/22 12:03:53 INFO Diff written to public_customers_large_diffs-20250722120353
2025/07/22 12:03:53 INFO No report was written. To build the JSON report, run: ace diff-report --diff-file public_customers_large_diffs-20250722120353 --format json
```

## Sample Output (no differences)

```
2025/07/22 12:05:59 INFO Cluster acctg exists
2025/07/22 12:05:59 INFO Connections successful to nodes in cluster
2025/07/22 12:05:59 INFO Table public.customers_large is comparable across nodes
2025/07/22 12:05:59 INFO table-diff: 8 connections to node n1
2025/07/22 12:05:59 INFO table-diff: 8 connections to node n2
2025/07/22 12:05:59 INFO table-diff: 8 connections to node n3
2025/07/22 12:05:59 INFO Using 16 CPUs, up to 8 comparison tasks at the same time
Hashing initial ranges: 168 / 177 [======================================================================>----] 1s | 0s
2025/07/22 12:06:01 INFO Table diff comparison completed for public.customers_large
2025/07/22 12:06:01 INFO ✔ TABLES MATCH
```

### How `table-diff` Works

ACE optimises comparisons with multiprocessing and block hashing:

- It splits work into blocks (`--block-size`) and computes their hashes with several workers per node, one per connection (`--max-connections`). If hashes mismatch for a block, each node reads the key and a short hash of every row of the block once; the keys of the node with fewer rows go into a map, and the other node is checked against it. Only the rows that differ are then read in full, by primary key. The keys of one block may use at most `table_diff.key_map_max_memory_mb` of memory (default 512). `--concurrency-factor` sets how many such comparisons run at the same time.
- Runtime factors include host resources (CPU/memory), allowed parallelism, table size and row width (e.g., large JSON/bytea/embedding columns can slow hashing), distribution of differences (widely scattered diffs trigger more block fetches), and network latency to database nodes.

### Partitioned tables and inheritance

ACE always compares a table with the table of the same name on the other
nodes, and only the rows that this table stores itself. A row of a partition
belongs to the partition, and a row of an inheritance child belongs to the
child.

`table-diff` with the name of a partitioned table compares all its partitions
that store rows, on every level. With the name of a table that has child
tables through `INHERITS` it compares this table and all its descendants. It
compares them one after another, in the order of their names, and each table
is an object of its own:

- each table that differs has its own result directory,
  `<schema>_<partition>_diffs-<timestamp>/`. Run `table-repair` for each of
  them, with the name of the partition or the child;
- the run ends with a list of the tables that match, differ, are missing or
  failed, one [run summary](exit-codes.md) and one exit code;
- an error in one table does not stop the comparison of the next one;
- `--run-timeout`, `--max-diff-rows` and `--max-connections` count for each
  table on its own;
- with `--table-filter`, some of the tables can have no rows that the filter
  selects. It is an error only when no table has such rows.

The place of a row is a part of the data. When a row is in one partition on
one node and in another partition on the other node, for example because the
partition bounds differ, each of the two partitions has a difference. A
partition that exists on some nodes only is reported as missing, and its rows
are not compared. This includes a table that is partitioned on some nodes only.
A partition that is detached on one node still exists there as a table: it is
compared, and it is also reported as missing from the partitions of this node.
[`schema-diff --compare=structure`](schema-diff.md) compares the partition
bounds of the nodes.

`table-diff` reads each partition and child by its own name, so the user of
ACE needs the `SELECT` privilege on each of them: a privilege on the
partitioned table only is not enough.

Foreign tables of the tree are not compared. ACE writes their names to the
log. A foreign table stores no rows on its node, so a table that stores rows on
one node and is a foreign table on another is reported as missing there.

### Relations ACE does not compare

ACE compares heap tables. It refuses everything else in the pre-checks, with a
message saying why:

- **Foreign tables** (`file_fdw`, `postgres_fdw`, and so on) are refused.
  A command that finds tables by itself lists the foreign tables that it
  skips.
- **Views and materialized views** are refused. `schema-diff` compares views
  as DDL only and lists the ones it skipped for data comparison. When a table
  with the same name and a leading underscore exists next to the view (for
  example `public._events` beside `public.events`), the message mentions it.
  That table may be the one behind the view: tiering extensions such as
  [coldfront](https://github.com/pgEdge/coldfront) rename the real table this
  way and put a view in its place. If that is the case, compare the underscore
  table. The cold tier behind a coldfront view is a shared Iceberg catalog, so
  it has no per-node copies to compare, and a coldfront decoupled table has no
  PostgreSQL data at all.
- **Sequences, indexes, composite types, and TOAST tables** are refused with a
  message naming what the relation is.

If a view does stand in front of a coldfront tiered table, note that the
archiver moves rows from the hot table into Iceberg on a schedule, and the drop
of an archived partition reaches the other nodes through replicated DDL. In
that window the hot table legitimately differs between nodes. To compare only
rows still above the archive watermark, filter on the replicated watermark
table:

```sh
ace table-diff my-cluster public._events \
  --table-filter "ts >= (SELECT cutoff_time FROM coldfront.archive_watermark WHERE schema_name = 'public' AND table_name = 'events')"
```

### Tuning tips

1. Tune `--block-size`, `--max-connections` and `--concurrency-factor` for
   your hardware and data profile.
2. Use `--table-filter`/`-F` to narrow scope on very large tables.
    - Filters are applied inline (no temporary views) and recorded in the diff
      summary as both the raw filter and the effective filter (which also
      includes `--against-origin`/`--until` if set).
3. Prefer `--output html` when you'll manually review diffs.
    - The HTML report shows at most `max_html_rows` rows for each node pair
      (default `10000`). A row is one primary key: a value difference or a
      row missing on one node. Each row takes several kilobytes of markup, so
      a report with hundreds of thousands of rows is too large for a browser.
      When the diff has more rows, the report says so at the top and in each
      node pair section, and the full list stays in the result directory
      (`ace diff-report --format json` builds the JSON report from it). The
      report shows the blocks of the table in key order, and the rows of a
      block sorted by the text of the key, with all kinds of differences
      together. The last block shown can be cut.
    - The HTML report is built from the result directory, so you can build
      it again with other limits, without a database connection: see
      [diff-report](diff-report.md).
    - A repair plan that you build in a truncated report has rules only for
      the rows shown, and its `default_action` is `skip`. So when you run
      `table-repair` with that plan and the full diff file, the rows that the
      report did not show are not changed. The downloaded YAML starts with a
      comment that says this. To repair every row, run `table-diff` again with
      a larger `--max-html-rows`, or write the plan by hand.
    - Known limit: a plan rule matches a primary key and a kind of
      difference, not a node pair. With three or more nodes, a rule for a
      key shown in one pair also acts on the same key in another pair, even
      where the report hides it there. Check such keys before you run
      `table-repair`.
4. Use `--override-block-size` sparingly; the guardrails in `ace.yaml` prevent
   allocations that can overwhelm memory.
5. The `max_diff_rows` setting caps the number of differing rows that
   `table-diff` collects in a single run.
    - The cap applies globally across **all node pairs combined**, not to each
      pair individually. On a three-node cluster that diffs n1/n2 and n1/n3 at
      the same time, both pairs share the single cap. As a result, each pair
      can report fewer differences than the table actually contains. A row
      missing on one of three nodes counts once in each of its two pairs.
    - The cap is approximate. A block is compared completely or not at all,
      so the blocks that are in work when the cap is reached add their rows,
      and the result can have more rows than the cap. The blocks are
      compared in key order, so the result holds about the first
      differences by key.
    - The cap does not protect the memory of the client: the differing
      rows go to disk as soon as they are found. It limits the size of the
      result and the run time.
    - The `table-diff stopped after reaching max_diff_rows` warning indicates
      that the run hit the cap. Treat the reported result as partial whenever
      the warning appears. Re-run `table-diff` after each repair pass, and
      continue until the command reports `TABLES MATCH`.

### The diff result

When `table-diff` finds differences, it writes a result directory `<schema>_<table>_diffs-<timestamp>/`, with one file for each compared block that has differences. The report that `--output` asks for is built from it at the end of the run. A run that fails, times out or is stopped writes no result. See [diff-report](diff-report.md) for the layout. `repset-diff` and `schema-diff` write one result for each table.

### Commit timestamps and origins

For each row that differs, the diff reads its commit timestamp and its replication origin (`commit_ts` and `node_origin` in the result). The comparison does not use them. In a row of the result they are under the key `_spock_metadata_`, apart from the columns of the table, so a table can have columns with the same names. The server has them only with `track_commit_timestamp = on`. A physical standby gets them from its primary, so the setting of the primary counts for it, not its own.

At the start of the run, `table-diff` reads this setting on every node of the run. If it is off on at least one node, the run writes a warning that names the nodes, compares the table as usual, and does not read the timestamps and origins on any node. The summary of the result then has `"commit_ts_tracked": false`, and `commit_ts` and `node_origin` are null in every row. With `"commit_ts_tracked": true`, a null `commit_ts` means that the server has no timestamp for this row, for example because the row was written before the setting was turned on.

An option that selects rows by commit timestamp or origin (`--until`, `--against-origin`) needs the setting on every node. Otherwise the run stops with an error before the comparison.

`table-repair` refuses to use a result without timestamps for a repair that needs them: see [Repair without commit timestamps](../repair/table-repair.md#repair-without-commit-timestamps).

### Recovery-focused options

Use `--against-origin` when you need a diff scoped to transactions from a failed node; combine with `--until` to fence at a known commit timestamp. The diff summary records:
- `against_origin` (the value of `--against-origin`), `against_origin_resolved` (node name if known), `origin_only` (bool)
- `until` (commit timestamp fence)
- `table_filter` (raw) and `effective_filter` (combined predicates)

When running `table-repair` on an origin-only diff, you must pass `--recovery-mode` (see `table-repair` docs) or the repair will refuse to run.

### Scheduling runs

Add `--schedule --every=<duration>` to keep the diff running on a loop. The command performs an initial comparison immediately, then repeats after each interval until you stop the process:

```sh
./ace table-diff --schedule --every=1h my-cluster public.orders
```

All other flags (`--nodes`, `--block-size`, `--output`, and so on) are reused for every iteration.
