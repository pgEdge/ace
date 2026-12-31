# ACE Command Reference

ACE API commands are available in two flavors: 

* ACE commands for those users who are not using Merkle trees.
* ACE [`mtree` commands](#merkle-tree-commands) for those users who use Merkle trees.

## Commands

The commands in the first section of this page are designed for use without Merkle trees.

### `table-diff`

Compares a table between nodes and generates a diff report.

**Usage:**

`./ace table-diff [flags] [cluster] <schema.table>`

**Arguments:**

  - `[cluster]`: Optional cluster override. When omitted, ACE uses the `default_cluster` from `ace.yaml`.
  - `<schema.table>`: The fully qualified name of the table to compare.

**Flags:**

| Flag                   | Alias | Description                                                         | Default |
|------------------------|-------|---------------------------------------------------------------------|---------|
| `--dbname`             | `-d`  | Name of the database                                                |         |
| `--block-size`         | `-b`  | Number of rows per block                                            | 10000   |
| `--concurrency-factor` | `-c`  | CPU ratio for comparing differing blocks (0.0–4.0)                  | 0.5     |
| `--compare-unit-size`  | `-u`  | Deprecated: no longer used; ACE writes a warning                    |         |
| `--output`             | `-o`  | Report to write next to the result directory (`none`, `json` or `html`) | none    |
| `--nodes`              | `-n`  | Nodes to include in the diff (comma-separated, or "all")            | all     |
| `--table-filter`       | `-F`  | `WHERE` clause expression to use while diffing tables               |         |
| `--max-diff-rows`      |       | Approximate limit of the differing rows of all node pairs (0 = `table_diff.max_diff_rows` in `ace.yaml`, else no limit) | 0       |
| `--max-connections`    | `-M`  | Connections per node, a strict limit for the task when set (0 = `max_connections` in `ace.yaml`, else 8 for cutting and hashing) | 0 |
| `--block-timeout`      |       | Seconds for one query on one block (0 = no limit; default from `table_diff.block_timeout`) | 60      |
| `--run-timeout`        |       | Seconds for the diff of one table (0 = no limit; default from `table_diff.run_timeout`) | 0       |
| `--slicer`             |       | How to cut the table into blocks: `auto`, `cutter` or `sample`      | auto    |
| `--override-block-size`| `-B`  | Allow block sizes outside `ace.yaml` guardrails                     | false   |
| `--quiet`              | `-q`  | Log only warnings and errors, and show no progress bar              | false   |
| `--debug`              | `-v`  | Enable debug logging                                                | false   |
| `--schedule`           | `-S`  | Run the diff repeatedly on a timer (requires `--every`)             | false   |
| `--every`              | `-e`  | Go duration string (e.g., `30m`, `2h`) used with `--schedule`       |         |

**Example:**

```sh
./ace table-diff --nodes="n1,n2" --dbname=mydatabase my-cluster public.my_table 
```

Add `--schedule --every=<duration>` to keep the comparison running until you cancel the command.

A diff that finds differences writes a result directory named `<schema>_<table>_diffs-<timestamp>`. `table-repair`, `table-rerun` and `diff-report` read it. With `--output json` or `--output html`, ACE also writes a report with the same name next to it (for example `public_my_table_diffs-20231027100000.html`); `ace diff-report` builds either report later from the directory. The HTML diff report provides an easy-to-read, colour coded table of differences between nodes.


### `table-repair`

Repairs table inconsistencies using a diff file.

**Usage:**

`./ace table-repair [cluster] <schema.table> [flags]`

**Arguments:**

  - `[cluster]`: Optional cluster override. When omitted, ACE uses the `default_cluster` from `ace.yaml`.
  - `<schema.table>`: The fully qualified name of the table to repair.

**Flags:**

| Flag                | Alias | Description                                                          | Default |
|---------------------|-------|----------------------------------------------------------------------|---------|
| `--diff-file`       | `-f`  | Path to the diff file (**required**)                                 |         |
| `--dbname`          | `-d`  | Name of the database                                                 |         |
| `--source-of-truth` | `-r`  | Name of the node to be considered the source of truth; see [table-repair](commands/repair/table-repair.md#syntax) for when it is required |         |
| `--nodes`           | `-n`  | Nodes to include for cluster info (comma-separated, or "all")        | all     |
| `--dry-run`         | `-y`  | Show what would be done without executing                            | false   |
| `--generate-report` | `-g`  | Write a JSON audit report under `reports/<date>/`                    | false   |
| `--insert-only`     | `-i`  | Only perform inserts, no updates or deletes                          | false   |
| `--upsert-only`     | `-P`  | Only perform upserts (insert or update), no deletes                  | false   |
| `--fix-nulls`       | `-X`  | Fill NULL columns on each node using non-NULL values from its peers  | false   |
| `--bidirectional`   | `-Z`  | Perform insert-only repairs in both directions                       | false   |
| `--fire-triggers`   | `-t`  | Fire triggers during repairs                                         | false   |
| `--preserve-origin` |       | Keep the origin and commit timestamp of the source rows, where possible | false   |
| `--quiet`           | `-q`  | Log only warnings and errors                                         | false   |
| `--debug`           | `-v`  | Enable debug logging                                                 | false   |

**Example:**

```sh
./ace table-repair my-cluster public.my_table \
  --diff-file=public_my_table_diffs-20231027100000 \
  --source-of-truth=n1
``` 

Repair reports (when requested) are written to `reports/<YYYY-MM-DD>/repair_report_<HHMMSS.mmm>.json`, while dry runs use the same directory with a `dry_run_report_` prefix.

### `table-rerun`

Re-runs a diff from a file to check for persistent differences.

**Usage:**

`./ace table-rerun [flags] [cluster]`

**Arguments:**

  - `[cluster]`: Optional cluster override. When omitted, ACE uses the `default_cluster` from `ace.yaml`.

**Flags:**

| Flag                  | Alias | Description                                                        | Default |
|-----------------------|-------|--------------------------------------------------------------------|---------|
| `--diff-file`         | `-f`  | Path to the diff result directory to re-run (**required**)         |         |
| `--output`            | `-o`  | Report to write next to the new result (`none`, `json` or `html`) | none    |
| `--dbname`            | `-d`  | Name of the database                                               |         |
| `--nodes`             | `-n`  | Nodes to include in the diff (comma-separated, or "all")           | all     |
| `--run-timeout`       |       | Seconds for the whole rerun (0 = no limit; default from `table_diff.run_timeout`) | 0       |
| `--quiet`             | `-q`  | Log only warnings and errors                                       | false   |
| `--debug`             | `-v`  | Enable debug logging                                               | false   |


**Example:**

```sh
./ace table-rerun --diff-file=public_my_table_diffs-20231027100000 --dbname=mydatabase my-cluster
```

If any rows still differ, `table-rerun` writes a new result directory named `<schema>_<table>_diffs-<timestamp>`; otherwise it logs a success message without producing a new result.
 
### `schema-diff`

Compares schemas across nodes in a pgEdge cluster. By default, `schema-diff` performs a `table-diff` on every table in the schema and reports differences. Alternatively, `schema-diff` could also be used to compare if two or more nodes have the same set of tables, views, functions, and indices, which can be achieved by passing in `ddl-only`

**Usage:**

`./ace schema-diff [flags] [cluster] <schema>`

**Arguments:**

  - `[cluster]`: Optional cluster override. When omitted, ACE uses the `default_cluster` from `ace.yaml`.
  - `<schema>`: The name of the schema to compare.

**Flags:**

| Flag                   | Alias | Description                                                             | Default |
|------------------------|-------|-------------------------------------------------------------------------|---------|
| `--dbname`             | `-d`  | Name of the database                                                    |         |
| `--block-size`         | `-b`  | Number of rows per block                                                | 10000   |
| `--concurrency-factor` | `-c`  | CPU ratio for comparing differing blocks (0.0–4.0)                      | 0.5     |
| `--compare-unit-size`  | `-u`  | Deprecated: no longer used; ACE writes a warning                        |         |
| `--output`             | `-o`  | Report to write next to the result of each table (`none`, `json` or `html`). With `--compare=structure`, `json` prints the findings as JSON and `html` is refused | none    |
| `--nodes`              | `-n`  | Nodes to include in the diff (comma-separated, or "all")                | all     |
| `--table-filter`       | `-F`  | `WHERE` clause expression to use while diffing tables                   |         |
| `--max-connections`    | `-M`  | Connections per node, a strict limit for the task when set (0 = `max_connections` in `ace.yaml`, else 8 for cutting and hashing) | 0 |
| `--block-timeout`      |       | Seconds for one query on one block (0 = no limit; default from `table_diff.block_timeout`) | 60      |
| `--run-timeout`        |       | Seconds for the diff of each table (0 = no limit; default from `table_diff.run_timeout`) | 0       |
| `--slicer`             |       | How to cut each table into blocks: `auto`, `cutter` or `sample`         | auto    |
| `--override-block-size`| `-B`  | Allow block sizes outside `ace.yaml` guardrails                         | false   |
| `--quiet`              | `-q`  | Log only warnings and errors, and show no progress bar                  | false   |
| `--debug`              | `-v`  | Enable debug logging                                                    | false   |
| `--schedule`           | `-S`  | Run the diff repeatedly on a timer (requires `--every`)                 | false   |
| `--every`              | `-e`  | Go duration string (e.g., `24h`) used with `--schedule`; not valid with `--ddl-only` |         |


**Example:**

```sh
./ace schema-diff --dbname=mydatabase my-cluster public
```

Omit `--ddl-only` if you want to combine the command with `--schedule --every=<duration>` for recurring comparisons.

When `--ddl-only` is omitted, each table uses `table-diff` with the same block size, concurrency factor, output format, and override behaviour supplied here.

### `repset-diff`

Performs a `table-diff` on every table in a replication set and reports differences.

**Usage:**

`./ace repset-diff [flags] [cluster] <repset>`

**Arguments:**

  - `[cluster]`: Optional cluster override. When omitted, ACE uses the `default_cluster` from `ace.yaml`.
  - `<repset>`: The name of the replication set to compare.

**Flags:**

| Flag                    | Alias | Description                                                                 | Default |
|-------------------------|-------|-----------------------------------------------------------------------------|---------|
| `--dbname`              | `-d`  | Name of the database                                                        |         |
| `--nodes`               | `-n`  | Nodes to include in the diff (comma-separated, or "all")                    | all     |
| `--skip-tables`         | `-T`  | Tables to exclude from the diff (comma-separated)                           |         |
| `--skip-file`           | `-s`  | File containing a list of tables to exclude                                 |         |
| `--block-size`          | `-b`  | Rows per block when diffing tables                                          | 10000   |
| `--concurrency-factor`  | `-c`  | CPU ratio for comparing differing blocks (0.0–4.0)                           | 0.5     |
| `--compare-unit-size`   | `-u`  | Deprecated: no longer used; ACE writes a warning                            |         |
| `--output`              | `-o`  | Report to write next to the result of each table (`none`, `json` or `html`) | none    |
| `--table-filter`        | `-F`  | `WHERE` clause expression for every table                                   |         |
| `--max-connections`     | `-M`  | Connections per node, a strict limit for the task when set (0 = `max_connections` in `ace.yaml`, else 8 for cutting and hashing) | 0 |
| `--block-timeout`       |       | Seconds for one query on one block (0 = no limit; default from `table_diff.block_timeout`) | 60      |
| `--run-timeout`         |       | Seconds for the diff of each table (0 = no limit; default from `table_diff.run_timeout`) | 0       |
| `--slicer`              |       | How to cut each table into blocks: `auto`, `cutter` or `sample`             | auto    |
| `--override-block-size` | `-B`  | Allow block sizes outside `ace.yaml` guardrails                             | false   |
| `--quiet`               | `-q`  | Log only warnings and errors, and show no progress bar                      | false   |
| `--debug`               | `-v`  | Enable debug logging                                                        | false   |
| `--schedule`            | `-S`  | Run the replication-set diff repeatedly on a timer (requires `--every`)     | false   |
| `--every`               | `-e`  | Go duration string (e.g., `4h`) used with `--schedule`                      |         |

**Example:**

```sh
./ace repset-diff --dbname=mydatabase my-cluster my_repset
```

Add `--schedule --every=<duration>` to keep the sweep running until you stop the process.

Each table in the replication set is diffed with the same block size, concurrency factor, output format, and override behaviour provided on the command line.

### `spock-diff`

Compares spock metadata across cluster nodes.

**Usage:**

`./ace spock-diff [flags] [cluster]`

**Arguments:**

  - `[cluster]`: Optional cluster override. When omitted, ACE uses the `default_cluster` from `ace.yaml`.

**Flags:**

| Flag         | Alias | Description                       | Default |
|--------------|-------|-----------------------------------|---------|
| `--dbname`   | `-d`  | Name of the database              |         |
| `--nodes`    | `-n`  | Nodes to include in the diff      | all     |
| `--output`   | `-o`  | Output format                     | json    |
| `--quiet`    | `-q`  | Log only warnings and errors      | false   |
| `--debug`    | `-v`  | Enable debug logging              | false   |


**Example:**

```sh
./ace spock-diff --dbname=mydatabase my-cluster
``` 


## Merkle Tree Commands

`mtree` commands provide a more advanced and efficient way to compare tables using Merkle trees. This method is suitable for very large tables where a full table scan is too slow.

#### `mtree init`

Initialises the required database objects for Merkle tree operations on all nodes in a cluster. This includes creating a dedicated schema, tables for metadata, and setting up publications and replication slots for change data capture (CDC).

`mtree init` creates the schema `mtree.schema` (default `pgedge_ace`), marks it with a comment and gives no privileges on it to other roles. Every Merkle tree object except the publication and the replication slot is in this schema. If the schema already exists without this comment, for example `public`, a schema of your own or the schema of an earlier ACE release, `mtree init` stops with an error and changes nothing on that node. `mtree teardown` drops this schema with `CASCADE`, so do not keep other objects in it and do not create objects that depend on its objects. Connect ACE with a role of its own that applications do not use; see [The database role of ACE](configuration.md#the-database-role-of-ace).

`mtree init` runs only on nodes where it did not run before. If the schema of ACE already exists with its comment on a node of the command, `mtree init` finds it in its check at the start and stops with an error before it changes any node: the publication, the replication slot, the list of tracked tables and the trees stay as they were. To start change tracking again from nothing, run `mtree teardown` first; it removes all trees of the node. If two `mtree init` run on one node at the same time, one of them creates the schema and the other one stops with the same error on that node; the nodes that it initialised before that node keep the schema. If `mtree init` fails half way, the node has the schema: run `mtree teardown`, then `mtree init` again.

**Usage:**

`./ace mtree init [flags] [cluster]`

**Arguments:**

  - `[cluster]`: Optional cluster override. When omitted, ACE uses the `default_cluster` from `ace.yaml`.

**Flags:**

| Flag       | Alias | Description                                      | Default |
|------------|-------|--------------------------------------------------|---------|
| `--dbname` | `-d`  | Name of the database                             |         |
| `--nodes`  | `-n`  | Nodes to include (comma-separated, or "all")     | all     |
| `--quiet`  | `-q`  | Log only warnings and errors                     | false   |
| `--debug`  | `-v`  | Enable debug logging                             | false   |

**Example:**

```sh
./ace mtree init --dbname=mydatabase my-cluster
```

#### `mtree build`

Builds a Merkle tree for a specific table on all nodes in the cluster. This command should be run after `mtree init`.

**Usage:**

`./ace mtree build [flags] [cluster] <schema.table>`

**Arguments:**

-  `[cluster]`: Optional cluster override. When omitted, ACE uses the `default_cluster` from `ace.yaml`.

**Flags:**

| Flag                    | Alias | Description                                                           | Default |
|-------------------------|-------|-----------------------------------------------------------------------|---------|
| `--dbname`              | `-d`  | Name of the database                                                  |         |
| `--nodes`               | `-n`  | Nodes to include (comma-separated, or "all")                          | all     |
| `--block-size`          | `-b`  | Number of rows per leaf block                                         | 10000   |
| `--max-cpu-ratio`       | `-m`  | Share of this host's CPUs to use as parallel workers per node         | 0.5     |
| `--max-connections`     | `-M`  | Maximum database connections per node, at least 3 (0 = `mtree.max_connections`, else derived from ratio) | 0 |
| `--override-block-size` | `-B`  | Skip block size check and allow potentially unsafe block sizes        | false   |
| `--analyse`             | `-a`  | Run `ANALYZE` on the table on every node before building the tree     | false   |
| `--write-ranges`        | `-w`  | Write the calculated block ranges to a JSON file                      | false   |
| `--ranges-file`         | `-k`  | Path to a file with pre-computed block ranges to use for the build    |         |
| `--quiet`               | `-q`  | Log only warnings and errors, and show no progress bar                | false   |
| `--debug`               | `-v`  | Enable debug logging                                                  | false   |

**Example:**

```sh
./ace mtree build --dbname=mydatabase my-cluster public.my_table
```

#### `mtree table-diff`

Compares the Merkle trees of a table across nodes to find inconsistencies. It generates a diff report similar to the standard `table-diff` command. By default, it first updates the Merkle trees with the latest changes using CDC before performing the diff.

**Usage:**

`./ace mtree table-diff [flags] [cluster] <schema.table>`

**Arguments:**

  - `[cluster]`: Optional cluster override. When omitted, ACE uses the `default_cluster` from `ace.yaml`.

**Flags:**

| Flag              | Alias | Description                                                            | Default |
|-------------------|-------|------------------------------------------------------------------------|---------|
| `--dbname`        | `-d`  | Name of the database                                                   |         |
| `--nodes`         | `-n`  | Nodes to include (comma-separated, or "all")                           | all     |
| `--max-cpu-ratio` | `-m`  | Share of this host's CPUs to use as parallel workers per node          | 0.5     |
| `--max-connections` | `-M` | Maximum database connections per node (0 = `mtree.max_connections`, else derived from ratio) | 0 |
| `--output`        | `-o`  | Report to write next to the result directory (`none`, `json` or `html`) | none    |
| `--skip-cdc`      | `-U`  | Skip CDC processing (only rehash dirty blocks and compare)            | false   |
| `--quiet`         | `-q`  | Log only warnings and errors, and show no progress bar                 | false   |
| `--debug`         | `-v`  | Enable debug logging                                                   | false   |


**Example:**

```sh
./ace mtree table-diff --dbname=mydatabase my-cluster public.my_table
```

The command writes a result directory; `--output json` or `--output html` adds a report with the same name next to it.

#### `mtree update`

Manually triggers an update of a Merkle tree for a table using the captured changes from CDC. This can also be used to rebalance the tree.

**Usage:**

`./ace mtree update [flags] [cluster] <schema.table>`

**Arguments:**

  - `[cluster]`: Optional cluster override. When omitted, ACE uses the `default_cluster` from `ace.yaml`.

**Flags:**

| Flag              | Alias | Description                                      | Default |
|-------------------|-------|--------------------------------------------------|---------|
| `--dbname`        | `-d`  | Name of the database                             |         |
| `--nodes`         | `-n`  | Nodes to include (comma-separated, or "all")     | all     |
| `--max-cpu-ratio` | `-m`  | Share of host CPUs used as workers per node      | 0.5     |
| `--max-connections` | `-M` | Max DB connections per node (0 = `mtree.max_connections`, else derived from ratio) | 0 |
| `--rebalance`     | `-l`  | Rebalance the tree by merging small blocks       | false   |
| `--quiet`         | `-q`  | Log only warnings and errors, and show no progress bar | false   |
| `--debug`         | `-v`  | Enable debug logging                             | false   |


**Example:**

```sh
./ace mtree update --rebalance --dbname=mydatabase my-cluster public.my_table
```

#### `mtree listen`

Starts a long-running process that listens for database changes via CDC and automatically updates the Merkle trees for all tracked tables.

**Usage:**

`./ace mtree listen [flags] [cluster]`

**Arguments:**

  - `[cluster]`: Optional cluster override. When omitted, ACE uses the `default_cluster` from `ace.yaml`.

**Flags:**

| Flag       | Alias | Description                                  | Default |
|------------|-------|----------------------------------------------|---------|
| `--dbname` | `-d`  | Name of the database                         |         |
| `--nodes`  | `-n`  | Nodes to include (comma-separated, or "all") | all     |
| `--quiet`  | `-q`  | Log only warnings and errors                 | false   |
| `--debug`  | `-v`  | Enable debug logging                         | false   |

**Example:**

```sh
./ace mtree listen --dbname=mydatabase my-cluster
```

#### `mtree teardown-table`

Removes all database objects associated with a Merkle tree for a specific table. This includes the tree data, metadata, and removing the table from the CDC publication.

**Usage:**

`./ace mtree teardown-table [flags] [cluster] <schema.table>`

**Arguments:**

  - `[cluster]`: Optional cluster override. When omitted, ACE uses the `default_cluster` from `ace.yaml`.

**Flags:**

| Flag       | Alias | Description                                  | Default |
|------------|-------|----------------------------------------------|---------|
| `--dbname` | `-d`  | Name of the database                         |         |
| `--nodes`  | `-n`  | Nodes to include (comma-separated, or "all") | all     |
| `--quiet`  | `-q`  | Log only warnings and errors                 | false   |
| `--debug`  | `-v`  | Enable debug logging                         | false   |

**Example:**

```sh
./ace mtree teardown-table --dbname=mydatabase my-cluster public.my_table
```

#### `mtree teardown`

Stops CDC and, on every node of the command (`--nodes`), drops the publication and the replication slot that `mtree init` created, then the schema of ACE (`mtree.schema`) with `CASCADE`. Every Merkle tree with its key type, the metadata tables and the `bytea_xor` function go with the schema, and so does any other object in the schema or any object that depends on one of them. Teardown drops the publication and the slot named in `ace.yaml` and the ones recorded in the schema, if they differ. These names must belong to ACE only. If a process still uses such a slot, teardown stops that process when the role of ACE may signal it, and fails otherwise. A schema that `mtree init` did not create is refused: teardown stops with an error and changes nothing on that node.

Before it changes any node, teardown looks for other mtree commands on every node of the command. If one works there, teardown does nothing and stops with exit code `4`. With `--force`, teardown does not look: it removes the schema even while other commands work with it, and these commands then fail. See [One command at a time on a table](commands/mtree/index.md#one-command-at-a-time-on-a-table).

**Usage:**

`./ace mtree teardown [flags] [cluster]`

**Arguments:**

  - `[cluster]`: Optional cluster override. When omitted, ACE uses the `default_cluster` from `ace.yaml`.

**Flags:**

| Flag       | Alias | Description                                  | Default |
|------------|-------|----------------------------------------------|---------|
| `--force`  |       | Do not take the tables first: remove the trees even if other ACE commands work with them | false |
| `--dbname` | `-d`  | Name of the database                         |         |
| `--nodes`  | `-n`  | Nodes to include (comma-separated, or "all") | all     |
| `--quiet`  | `-q`  | Log only warnings and errors                 | false   |
| `--debug`  | `-v`  | Enable debug logging                         | false   |


**Example:**

```sh
./ace mtree teardown --dbname=mydatabase my-cluster
``` 
