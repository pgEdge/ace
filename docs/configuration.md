# ACE Configuration

Before using ACE commands, you must provide connection and cluster information in the `ace.yaml` and `pg_service.conf` files.

ACE first attempts to use the Postgres service file to resolve connection information before falling back to the (legacy) `<cluster>.json` file for cluster details. Before invoking any ACE commands, use the following commands to create the configuration files:

```sh
./ace cluster init --path pg_service.conf
./ace config init --path ace.yaml
```

!!! info

    You must create and modify the configuration files before using either standard ACE API calls or mtree calls. A Postgres service file (or a legacy cluster definition JSON file) and a configuration file named `ace.yaml` are both required when running ACE.


## The ace.yaml file

The [`ace.sample.yaml` file](https://github.com/pgEdge/ace/blob/main/ace.sample.yaml) is a reference copy of the configuration that ACE ships, showing the default values used when calling the ACE commands.  The file contains properties that control the resources used by ACE commands; after creating your own `ace.yaml` file, use your choice of editor to customize the properties for your system:


<!-- TODO: Remove and/or update inapplicable fields -->
| Section --> Property | Description |
|---|---|
| postgres --> statement_timeout | **Equivalent to Postgres `statement_timeout`.** Aborts any query that exceeds the specified time (ms). `0` disables and is the default. Set a non-zero value to guard long-running operations. |
| postgres --> connection_timeout | **Equivalent to Postgres `connect_timeout`.** Max wait to connect (s). `0` = wait indefinitely. **Default: 10** |
| postgres --> application_name | Value reported in `application_name`. The connections that an mtree command opens to work with its tables use `ace mtree <command> <claim> <tag>` instead, so that other mtree commands can find them, and the connections of `table-repair` use `ace table-repair <claim> <tag>` (see [One repair of a table at a time](commands/repair/table-repair.md#one-repair-of-a-table-at-a-time)); the connections of CDC keep this value (see [One command at a time on a table](commands/mtree/index.md#one-command-at-a-time-on-a-table)). **Default: "ACE"** |
| postgres --> tcp_keepalives_idle | TCP keepalive idle time (s). **Default: 30** |
| postgres --> tcp_keepalives_interval | TCP keepalive interval (s). **Default: 10** |
| postgres --> tcp_keepalives_count | Number of keepalive probes before drop. **Default: 5** |
| postgres --> max_parallel_workers_per_gather | Not sent by default: the server setting and the planner decide how many parallel workers each query of ACE uses. They use the cores that the client-side workers of ACE leave idle. These workers come from the `max_parallel_workers` pool of the server, the same pool as the parallel workers of the application. Set a value of `0` or more to send it on every ACE connection, for example `0` to make the load of ACE depend on `max_connections` only. A negative value is the same as no value. **Default: not set** |
| postgres --> keep_server_seqscan | `false` sends `enable_seqscan = off` on every ACE connection. ACE reads user tables by ranges of the primary key; without planner statistics (no `ANALYZE` after a load or a restore), the planner can read the whole table with a sequential scan to return the first or the last block. The setting `enable_seqscan = off` discourages the planner from using a sequential scan when other methods are available, such as an index scan of the primary key, which reads only the rows of the block; it does not forbid a sequential scan. `true` sends nothing and keeps the server's own setting. **Default: false** |
| postgres --> client_connection_check_interval | Set on every ACE connection (ms) after it starts. If ACE stops without closing its connections, for example when the kernel kills it, a backend in the middle of a long query finds the lost client within this time, stops the query and releases its snapshot. Set to `-1` to leave the server's own setting in place. A server on Windows does not support the setting; ACE keeps the connection to such a server without it. **Default: 5000** |
| table_diff --> concurrency_factor | CPU ratio for the comparison of the blocks that differ (0.0–4.0, e.g. 0.5 uses half of available CPUs): the number of comparison tasks that run at the same time. The number of hash workers comes from `max_connections`. **Default: 0.5** |
| table_diff --> min_diff_block_size | Minimum diff block (row chunk) size. **Default: 1** |
| table_diff --> max_diff_block_size | Maximum diff block size. **Default: 1000000** |
| table_diff --> diff_block_size | Default for `block_size`, the number of rows in a block, in the `table-diff`, `repset-diff` and `schema-diff` jobs of `ace start` and requests of the HTTP API. A `block_size` in the job or in the request has priority. This is a legacy name for `block_size`, and the command line does not read it, also with `--schedule`. If the property is not set, the block size is `10000`, the same as the default of `--block-size`. **Default: not set** |
| table_diff --> compare_unit_size | No longer used. ACE accepts it and writes a warning; remove it from the file. |
| table_diff --> key_map_max_memory_mb | Memory limit, in MB, for the keys of one mismatched block, when table-diff, repset-diff and schema-diff look for the differing rows. A block that needs more stops the run with an error. Several blocks are compared at the same time, so the total can be the number of workers times this limit. `0` (or a negative value) means no limit. **Default: 512** |
| table_diff --> max_connections | Old name of `max_connections --> default`. ACE uses it only when `max_connections.default` is not set. **Default: 0** (not set) |
| table_diff --> block_timeout | Time limit (s) for one query on one block of `table-diff`, `repset-diff` and `schema-diff`: the hash of a block, or a key query or a row read of a block that differs. The wait for a free connection does not count. When a query hits the limit, ACE cancels it on the server and stops the diff with an error that names the node and the range. A large value lets ACE wait for a slow block; a small value limits how long one such query holds back vacuum on a node. The cutter is not under this limit; only `run_timeout` limits it. The sample query of `table_diff.slicer` is one query on the anchor node, so this limit applies to it. `0` means no limit. Override with `--block-timeout`. **Default: 60** |
| table_diff --> run_timeout | Time limit (s) for the diff of one table, and for one `table-rerun`. For `repset-diff` and `schema-diff` the limit applies to each table on its own. When the limit is reached, ACE cancels all its queries on all nodes and stops the diff with an error. `0` means no limit. Override with `--run-timeout`. **Default: 0** |
| table_diff --> slicer | How `table-diff`, `repset-diff` and `schema-diff` cut a table into blocks on the anchor node. `cutter` walks the primary-key index and gives exact blocks; it reads the heap for every row on a page that is not all-visible, so it is slow on a table that was not vacuumed recently. `sample` takes the block bounds from a `TABLESAMPLE SYSTEM` sample (10 sampled keys per block, so 1% of the pages for a block size of 1000); its cost does not depend on the visibility map, but its blocks are even only when the key does not follow the physical row order. `auto` takes the sample only when the absolute `pg_stats.correlation` of every primary-key column is below 0.1, more than 5% of the pages are not all-visible, the table has at least 100 blocks of rows, and there is no row filter (`--table-filter`, `--against-origin` or `--until`); otherwise it takes the cutter. It also takes the cutter if the sample query fails or gives fewer than 100 keys, or when the sample shows that rows with near keys share heap pages, before any block is hashed. Override with `--slicer`. **Default: auto** |
| max_connections --> default | Number of connections that one `table-diff` task opens to each node, and a strict limit for the whole task (see [Connections per node](#connections-per-node)). `0` means not set: then the task opens 8 connections for cutting and hashing, and the comparison can open more. **Default: 0** (not set) |
| max_connections --> nodes | Map from `<cluster>.<node>` to the number of connections for that node. It has priority over `max_connections.default`. **Default: none** |
| mtree --> max_connections | Maximum database connections per node for `mtree build`, `mtree update`, and `mtree table-diff`. It caps the pool; the `max_connections` section does not apply to mtree commands. One connection holds the tree's transaction and the rest run hash queries, so this also caps the busy backends per node. Must be at least `2` when set, and `3` for `mtree build`, which also runs cutting workers on the reference node out of the same pool. `0` derives the worker count from `--max-cpu-ratio` alone. **Default: 0** |
| mtree → cdc --> slot_name | Logical decoding slot name for mtree CDC. It must belong to ACE only: `mtree teardown` drops it. If a process still uses it, teardown stops that process when the role of ACE may signal it, and fails otherwise (see [The database role of ACE](#the-database-role-of-ace)). A configuration reload that changes it is refused as a whole, and no other setting of that reload is applied; restart ACE to use a new name. **Default: "ace_mtree_slot"** |
| mtree → cdc --> publication_name | Publication used for mtree CDC. It must belong to ACE only: `mtree teardown` drops it. A configuration reload that changes it is refused as a whole, and no other setting of that reload is applied; restart ACE to use a new name. **Default: "ace_mtree_pub"** |
| mtree → cdc --> cdc_processing_timeout | Wall-clock budget (s) for a CDC catch-up drain before it gives up. Progress is durable, so a timeout means "re-run or raise", not "rebuild". The budget does not limit the replay of the spool files that a drain does before it reads WAL: the drain applies all of these files. **Default: 300** |
| mtree → cdc --> cdc_metadata_flush_seconds | How often (s) CDC metadata is flushed to disk. **Default: 10** |
| mtree → cdc --> cdc_flush_batch_size | Largest number of CDC changes that ACE applies to the tree in one batch, in a bounded drain and in `mtree listen`. A batch holds many small transactions, or a part of one large transaction: a larger transaction is applied in several batches. Only primary keys are kept, so memory scales with key size, not row width; one CDC stream (one node of one command) holds at most six batches at a time: four in the queue, one in the apply and one that the stream collects. The replay of a spool file also sends at most this number of changes in one statement. **Default: 10000** |
| mtree → cdc --> cdc_apply_batch_ms | Longest time (ms) that CDC collects small transactions into one batch before it applies them in one tree transaction, in a bounded drain and in `mtree listen`. A batch goes to the tree earlier when it and the next transaction together reach `cdc_flush_batch_size` changes, or when a bounded drain has read everything up to its target. A larger value gives fewer tree transactions under load; with a low load, a change reaches the tree up to this time after its commit. `0` or a negative value means the default. **Default: 100** |
| mtree → cdc --> adaptive_drain_fraction | During a bounded CDC drain (`mtree update` / `mtree table-diff`), a table whose decoded UPDATE count exceeds `max(adaptive_drain_min_changes, adaptive_drain_fraction × table row estimate)` is escalated: instead of per-update block marking, all of its Merkle-tree blocks are marked dirty once and rehashed in bulk from live data on the following tree update. Inserts and deletes are always tracked individually regardless of escalation, so block split/merge maintenance is unaffected. This bounds drain cost for heavily-updated tables (a bulk rehash costs about as much as a tree build, while per-change marking grows linearly with the backlog). Set to `-1` to disable escalation; `0` is treated as use-the-default (`0.01`), so to escalate on the `adaptive_drain_min_changes` floor alone, set a very small positive fraction rather than `0`. Escalation never affects correctness — block hashes are always recomputed from live table data. **Default: 0.01** |
| mtree → cdc --> adaptive_drain_min_changes | Floor for the escalation threshold, so small tables and modest change volumes always use the precise per-change path. **Default: 1000** |
| mtree → cdc --> spool_dir | Directory on the ACE host where `mtree listen` keeps the changes of a tree while `mtree update` or `mtree table-diff` writes the hashes of that tree. The listener applies the changes of the other tables as usual. It applies the kept changes of a tree before the first batch of changes that arrives after the command ends, but not while it waits because the spool is full (see `spool_max_mb`). It syncs a file before it confirms the position of its changes to the server. It must be an absolute path: a relative path depends on the working directory of each command, so `mtree listen`, `mtree update` and `mtree table-diff` stop with an error when it is relative. The files of one node are in the subdirectory `<slot>/<system identifier>/<node>`, with the names of the slot and the node escaped. For each tree with kept changes, the listener also writes a mark to the ACE schema on the node, and the command that applies the file removes the mark. A command that finds a mark but not its file, because the file is in another directory, on another host, was lost in a crash of the host or is damaged, marks all leaves of the tree dirty: no change is lost, but the next `mtree update` computes all hashes of the tree again. To avoid this, use the same `spool_dir` on the same ACE host for all commands that drain the slot, in a directory that keeps its files after a reboot. Do not restore `spool_dir` from a backup apart from the databases of the nodes: an older copy of a file can miss changes that the slot has already confirmed, and ACE cannot see that they are missing; after such a restore, remove each tree of the slot with `mtree teardown-table` and build it again with `mtree build`, and do not use a tree until its build succeeds. Before you change `spool_dir` or the name of a node, stop `mtree listen` and run `mtree update` with the old values until it skips no node. A file that stays after that is not used, and ACE writes a warning about it; keep such a file until you know where it comes from. A command reads the spool of a node only while the replication slot exists on that node: without the slot it stops with an error, and the files stay. A file of another node or slot, or a file whose name is not the name of its tree and generation, is not used and stays, with a warning. Each new file gets a new name, so it never replaces a file that is already in the directory. A configuration reload that changes it is refused as a whole, and no other setting of that reload is applied. Empty means `ace/spool` in the configuration directory of the user, which each command takes from its environment (on Linux `$XDG_CONFIG_HOME/ace/spool`, or `~/.config/ace/spool` when `XDG_CONFIG_HOME` is not set). **Default: ""** |
| mtree → cdc --> spool_max_mb | Size limit (MB) of the spool files that one listener uses in `spool_dir`. When they reach it, the listener stops writing to them: a batch that changes a tree whose lock a command holds waits for that command, and the replication slot keeps WAL for this time. While it waits, it applies no file, also not the file of a tree whose lock is already free. Before each batch of changes, the listener first applies the files of the trees whose lock is free, and then checks the limit, so the files can grow past it by the data of one batch. A file that the listener does not use, such as a damaged file that no mark finds, does not count. `0` or a negative value means no limit. **Default: 0** |
| mtree --> schema | Schema of ACE for the Merkle tree objects. `mtree init` creates it and marks it with a comment. It refuses a schema that already exists: with the comment, init already ran on the node, and `mtree teardown` must run first (see [mtree init](commands/mtree/mtree-init.md)); without it, the schema does not belong to ACE. `mtree teardown` drops it with `CASCADE`. A configuration reload that changes it is refused as a whole, and no other setting of that reload is applied; restart ACE to use a new name. To move ACE to another schema, run `mtree teardown`, set the new name, restart ACE, run `mtree init` and build every tree again. **Default: "pgedge_ace"** |
| mtree → diff --> min_block_size | Minimum Merkle diff block size. **Default: 1000** |
| mtree → diff --> max_block_size | Maximum Merkle diff block size. **Default: 1000000** |
| mtree → diff --> key_map_max_memory_mb | Memory limit, in MB, for the keys of one work item when `mtree table-diff` looks for the differing rows. A work item that needs more stops the run with an error. `0` (or a negative value) means no limit. **Default: 512** |
| server --> listen_address | Address the ACE server listens on. **Default: "0.0.0.0"** |
| server --> listen_port | Port the ACE server listens on. **Default: 5000** |
| (root) --> schedule_jobs | Array of job definitions consumed by the scheduler (see [Scheduling ACE Runs](scheduling.md)). **Default: []** |
| (root) --> schedule_config | Array of cadence settings (`run_frequency` or `crontab_schedule`) that reference entries in `schedule_jobs`. **Default: []** |
| cert_auth --> use_cert_auth | Use client certificate authentication. **Default: true** |
| cert_auth --> ace_user_cert_file | Path to user/client certificate. **Default: "data/pg16/pki/admin-cert/admin.crt"** |
| cert_auth --> ace_user_key_file | Path to user/client private key. **Default: "data/pg16/pki/admin-cert/admin.key"** |
| cert_auth --> ca_cert_file | Path to CA certificate. **Default: "data/pg16/pki/ca.crt"** |

### Connections per node

`table-diff` (also when `repset-diff` or `schema-diff` runs it) opens a fixed number of connections N to each node before it starts to cut and hash a table, and keeps them open until the task ends. One node, the anchor, cuts the table into blocks: there, one connection in five goes to a cutting worker (at least one), and the rest go to hash workers. On the other nodes all N connections go to hash workers. When a cutting worker ends, its connection becomes one more hash worker.

N for a node comes from, in this order: `--max-connections` on the command line (or `max_connections` in the HTTP API or in a scheduled job), `max_connections.nodes.<cluster>.<node>`, `max_connections.default`, `table_diff.max_connections`, and 8.

```yaml
max_connections:
  default: 4
  nodes:
    demo.n1: 8
```

Some rules to know:

- The limit is per task. An API server or the scheduler can run several tasks at the same time in one process, and each task opens its own connections, so two tasks can use up to 2N connections to one node.
- A value that you set, on the command line or in this section, is a strict limit for the whole task: the comparison of the blocks that differ also runs on these N connections, with no more comparison tasks at the same time than N. If no value is set, the task opens 8 connections for cutting and hashing, and the comparison can open more connections to a node, up to the number that `table_diff.concurrency_factor` gives (one connection per comparison task, at least 4).
- If a server refuses a connection because it has no free connection slot (SQLSTATE 53300: the limit of the server, of the role or of the database), ACE goes on with the connections that it already has and writes a WARNING with the node, the number of connections it got and N. The comparison phase then runs no more tasks at the same time than the smallest number of connections over all nodes, and does not open new connections. If a node accepts no connection at all, the run stops with an error that names the node.
- The service file (`pg_service.conf`) is not used for this setting: libpq reads the same file and refuses unknown keys.
- `mtree` commands do not use this section. For them, `--max-connections` and `mtree.max_connections` keep their old meaning: an upper bound for the pool, where `0` means "compute from `--max-cpu-ratio`".



## The pg_service.conf File

ACE uses the [`pg_service.conf` file](https://www.postgresql.org/docs/current/libpq-pgservice.html) to find cluster and node details.  

ACE checks the following locations in this order:

1. The `ACE_PGSERVICEFILE` environment variable.
2. The `PGSERVICEFILE` environment variable.
3. The `pg_service.conf` file in the current directory.
4. `$HOME/.pg_service.conf`.
5. `/etc/pg_service.conf`.

After creating the file, add a base section named after the cluster (for example `[acctg]`) to capture shared options, and one section per node named in the form: `<cluster>.<node>`, such as `[acctg.n1]`. Then, update the template with the `host`, `port`, `database`, and credentials for each node before running ACE commands.

```bash
[acctg]
host=10.0.0.1
port=5432
dbname=acctg
user=rocky
password=1safepassword!
[acctg.n1]
host=10.0.0.2
port=5432
dbname=acctg
user=rocky
password=1safepassword!
[acctg.n2]
host=10.0.0.3
port=5432
dbname=acctg
user=rocky
password=1safepassword!
```

A node takes a value first from its own section and then from the section of the cluster, never from the section of another node. If neither has a user or a password, ACE uses the same defaults as other PostgreSQL clients, such as the `PGUSER` environment variable and the password file `~/.pgpass`.

If none of these files contain entries for the requested cluster, ACE attempts to read the `<cluster>.json` file.

## Selecting the nodes of a command

`--nodes` takes node names with commas between them, or `all` for every active node of the cluster. The same rule applies to every command, to both formats of the cluster configuration, and to `nodes` in the HTTP API and in scheduled jobs:

- Each name must be an active node of the cluster. Otherwise the command stops before it connects to a node, and the error names each such node. In a `pg_service.conf` file every node is active; in a JSON file, a node with `is_active` set to `on` or `yes`.
- A list without a name is an error. A request or a job without `nodes`, or a request with an empty array, means `all`.
- A name given twice counts once.

A command that compares nodes needs at least two selected nodes.

## The database role of ACE

ACE connects to every node as the user in `pg_service.conf`. Give ACE a role of its own on every node: not a superuser, not the owner of the database, not a role that applications use, and without `pg_signal_backend`. `mtree teardown` drops the schema of ACE with `CASCADE`, and with it every object that depends on an object of ACE, whoever owns it. A role of its own keeps other roles away from these objects, but privileges cannot rule out every case; the list below names the cases that they leave open.

The role needs:

- `CREATE` on the database. `mtree init` creates the schema of ACE (`mtree.schema`): the schema belongs to this role, has a comment of ACE and gives no privileges to other roles. `mtree teardown` drops only a schema with this comment, with `CASCADE`. Do not put other objects into this schema and do not give other roles privileges on it.
- `REPLICATION`: the CDC of Merkle trees uses a logical replication slot. A logical replication connection matches the database name in `pg_hba.conf`, not the keyword `replication`, so an ordinary entry for the database is enough.
- `USAGE` on the schemas and `SELECT` on the tables that ACE compares.
- For the diff commands on a Spock node, `USAGE` on the schema `spock` and `SELECT` on the table `spock.node`: ACE reads the names of the row origins there. Without these rights a diff still compares the rows, but it writes a warning and shows the numbers of the origins, and `--against-origin` fails. `repset-diff` also needs `SELECT` on `spock.replication_set` and `spock.tables`, and `spock-diff` on `spock.subscription` and `spock.tables`; these two commands fail without them.
- For a table with a Merkle tree, membership in the role that owns the table: PostgreSQL adds a table to a publication only for its owner.
- For `table-repair`, `INSERT`, `UPDATE` and `DELETE` on the tables and the right to set `session_replication_role` (`GRANT SET ON PARAMETER`, PostgreSQL 15 and later). On a Spock node, also `USAGE` on the schema `spock` and `EXECUTE` on `spock.repair_mode(boolean)`.
- For `table-repair --preserve-origin`, `EXECUTE` on the functions `pg_replication_origin_create`, `pg_replication_origin_session_setup`, `pg_replication_origin_session_reset` and `pg_replication_origin_xact_setup`.
- For `table-repair --preserve-origin`, and for `table-repair --recovery-mode` when ACE chooses the source of truth, `SELECT` on the view `pg_replication_origin_status` and `EXECUTE` on the function `pg_show_replication_origin_status`, which the view calls. By default, PostgreSQL gives the rights on the view and on all these functions only to superusers; `REPLICATION` does not include them. On a Spock node, also `SELECT` on the tables `spock.node` and `spock.subscription`.
- For the HTTP API, membership in the roles of the API clients (see [certs.md](certs.md)).

A repair through the HTTP API uses two roles. In each transaction that changes rows, ACE first sets `session_replication_role` and starts the repair mode of Spock as its own role. Then it changes to the role of the API client, and everything after that, up to the end of the transaction, runs as the role of the client, also the triggers that fire. The comparisons of values for a repair plan run as this role too. So the role of the client itself needs:

- `USAGE` on the schemas of the tables and of the types of their columns, and `SELECT`, `INSERT`, `UPDATE` and `DELETE` on the tables.
- On a Spock node, `USAGE` on the schema `spock` and `EXECUTE` on `spock.repair_mode(boolean)`, because ACE ends the repair mode as this role.
- For `preserve_origin`, `EXECUTE` on `pg_replication_origin_xact_setup`.

Privileges do not cover everything:

- A role with `REPLICATION` can drop any replication slot. `mtree.cdc.slot_name` and `mtree.cdc.publication_name` must name objects that only ACE uses: `mtree teardown` drops them. If a process uses such a slot, `mtree teardown` stops it when the role may do so: with `pg_signal_backend`, or as a member of the role of that process, such as the owner of a table. Otherwise the drop fails.
- Membership in the role that owns a table gives the right to change or drop that table. ACE does not drop tables of the user.
- A superuser, a role with `pg_read_all_data` or `pg_write_all_data`, and a member of the role of ACE can use the schema of ACE, so they can create objects that depend on the objects of ACE, for example a view of a tree table. `mtree teardown` drops such objects together with the schema of ACE.

Example for one node; run the same on every node:

```sql
CREATE ROLE ace LOGIN REPLICATION PASSWORD '...';
GRANT CREATE ON DATABASE appdb TO ace;
GRANT USAGE ON SCHEMA app TO ace;
GRANT SELECT ON ALL TABLES IN SCHEMA app TO ace;
-- Diff commands on a Spock node
GRANT USAGE ON SCHEMA spock TO ace;
GRANT SELECT ON spock.node, spock.subscription, spock.replication_set, spock.tables TO ace;
-- Tables with a Merkle tree: membership in the owner of the tables.
GRANT app_owner TO ace;
-- table-repair
GRANT INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA app TO ace;
GRANT SET ON PARAMETER session_replication_role TO ace;
GRANT USAGE ON SCHEMA spock TO ace;
GRANT EXECUTE ON FUNCTION spock.repair_mode(boolean) TO ace;
-- table-repair --preserve-origin
GRANT EXECUTE ON FUNCTION
  pg_replication_origin_create,
  pg_replication_origin_session_setup,
  pg_replication_origin_session_reset,
  pg_replication_origin_xact_setup
  TO ace;
-- table-repair --preserve-origin and --recovery-mode
GRANT SELECT ON pg_replication_origin_status TO ace;
GRANT EXECUTE ON FUNCTION pg_show_replication_origin_status TO ace;
GRANT SELECT ON spock.node, spock.subscription TO ace;
-- HTTP API: for the role of each API client, here api_user
GRANT api_user TO ace;
GRANT USAGE ON SCHEMA app, spock TO api_user;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA app TO api_user;
GRANT EXECUTE ON FUNCTION spock.repair_mode(boolean) TO api_user;
GRANT EXECUTE ON FUNCTION pg_replication_origin_xact_setup TO api_user;
```

And in `pg_hba.conf`, one entry for the database covers the logical replication connection too:

```
host  appdb  ace  10.0.0.0/24  scram-sha-256
```
