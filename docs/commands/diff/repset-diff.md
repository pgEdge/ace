# repset-diff

Runs `table-diff` on every table in a replication set and reports differences.

**Usage**

```
./ace repset-diff [flags] [cluster] <repset>
```

**Arguments**

- `[cluster]` — Optional; overrides `default_cluster`.
- `<repset>` — Replication set name.

**Flags**

| Flag | Alias | Description | Default |
|------|-------|-------------|---------|
| `--dbname` | `-d` | Database name |  |
| `--nodes` | `-n` | Nodes to include (comma or `all`). ACE takes the tables of the set only from these nodes, so at least one of them must have it | `all` |
| `--skip-tables` | `-T` | Comma list of tables to exclude |  |
| `--skip-file` | `-s` | File with list of tables to exclude |  |
| `--block-size <int>` | `-b` | Rows per block when diffing each table. Default `10000`. |
| `--concurrency-factor <float>` | `-c` | CPU ratio for the comparison of the blocks that differ (0.0–4.0); the number of hash workers comes from `--max-connections`. Default `0.5`. |
| `--compare-unit-size <int>` | `-u` | Deprecated: no longer used. ACE accepts it and writes a warning. |
| `--output <none\|json\|html>` | `-o` | The report to write next to the result directory of each table: `none`, `json` or `html`. Default `none`. |
| `--max-connections <int>` | `-M` | Number of connections that ACE opens to each node for one `table-diff` task. A value that you set, here or in the `max_connections` section of `ace.yaml`, is a strict limit for the whole task. `0` takes the value from `ace.yaml`; if it sets none, ACE opens 8 connections for cutting and hashing, and comparing the blocks that differ can use more (see [Connections per node](../../configuration.md#connections-per-node)). | 0 |
| `--block-timeout <int>` |  | Time limit in seconds for one query on one block of a table. `0` means no limit. | `table_diff.block_timeout`, or `60` |
| `--run-timeout <int>` |  | Time limit in seconds for the diff of each table, counted for each table on its own. `0` means no limit. | `table_diff.run_timeout`, or `0` |
| `--slicer <auto\|cutter\|sample>` |  | How to cut each table into blocks; see `table-diff`. | `table_diff.slicer`, or `auto` |
| `--table-filter <WHERE>` | `-F` | Optional SQL `WHERE` clause applied to every table on every node before hashing. A table that does not have a column of the clause cannot be compared. |  |
| `--override-block-size` | `-B` | Allow block sizes outside `ace.yaml` guardrails. |
| `--quiet` | `-q` | Log only warnings and errors, and show no progress bar | `false` |
| `--debug` | `-v` | Debug logging | `false` |
| `--schedule` | `-S` | Run the diff repeatedly on a timer (requires `--every`). |
| `--every <duration>` | `-e` | Go duration string (for example, `30m`, `6h`). Used with `--schedule`. |

**Example**

```sh
./ace repset-diff --dbname=mydatabase my-cluster my_repset
```

Each table in the replication set is diffed with the same block size, concurrency factor, output format, and override behaviour you provide here.

### Partitioned tables and inheritance

The run compares the tables that store rows, by their names. A partitioned table of the set stands for all its partitions, and a table with child tables for itself and all its descendants, also when they are not in the set themselves. A table that is in the set in more than one way is compared once. See [table-diff](table-diff.md#partitioned-tables-and-inheritance) for the rules.

`--skip-tables` and `--skip-file` use the same rule: the name of a partitioned table excludes all its partitions, and the name of a table with child tables excludes the table and all its descendants. To exclude one partition, use its name.

### Scheduling runs

Combine `--schedule` with `--every=<duration>` to keep the replication-set sweep running until you cancel it:

```sh
./ace repset-diff --schedule --every=4h --dbname=mydatabase my-cluster my_repset
```

ACE runs the job immediately, waits for the interval, then repeats in the same process.
