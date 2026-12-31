# ACE HTTP API

ACE exposes a REST-style HTTP API that mirrors a subset of CLI commands. All operations are asynchronous: requests enqueue a task and return a task ID for polling.

## Base URL and authentication

- Base path: `/api/v1`
- Transport: HTTPS only.
- Mutual TLS is required. The server requires a client certificate signed by `cert_auth.ca_cert_file`.
- Optional allowlist: `server.allowed_common_names`. If set, the client certificate CN must be in this list.
- Optional revocation: `server.client_crl_file` is checked and must be valid.
- The client certificate common name (CN) becomes the DB role used by API-initiated tasks that require a role (for example, `table-repair` uses `SET ROLE`).

Server-side settings used by the API:

- `server.listen_address` (default `0.0.0.0`)
- `server.listen_port` (default `5000`)
- `server.tls_cert_file`, `server.tls_key_file` (required)
- `server.client_crl_file` (optional)
- `server.allowed_common_names` (optional)
- `server.taskstore_path` (optional; defaults to `ACE_TASKS_DB` or `./ace_tasks.db`)

For certificate generation, PostgreSQL SSL setup, and role mapping examples, see [Certificate setup](certs.md).

## Common request/response behavior

- All write endpoints are `POST` and accept `application/json`.
- A field that the endpoint does not have, or a value of a wrong type, is an error: the answer is `400` with the name of the field, and no task starts. To use the default of an optional field, omit the field.
- Successful submissions return `202 Accepted`:

```json
{
  "task_id": "uuid",
  "status": "QUEUED"
}
```

- Errors return a JSON body:

```json
{
  "error": "message"
}
```

Typical error codes: `400`, `401`, `404`, `405`, `409`, `500`.

An mtree request whose table another ACE process holds gets `409 Conflict` at once, and no task starts (see [One command at a time on a table](commands/mtree/index.md#one-command-at-a-time-on-a-table)). The exceptions are `/mtree/update` and `/mtree/diff` of a table that `mtree listen` holds: the task starts, as that section describes. The answer names the node, the table and the holder: its command and backend PID, and its client address (`host`) and start time when the role of ACE may see them. For `/mtree/teardown`, `table` is empty:

```json
{
  "error": "table_busy",
  "message": "table public.orders is busy on node n1: another ACE process works with the table (...). HINT: ...",
  "node": "n1",
  "table": "public.orders",
  "holder": {
    "host": "ace-01",
    "ace_version": "3.1.0",
    "command": "mtree update",
    "arguments": {"task_id": "...", "invoked_by": "api"},
    "started_at": "2026-12-03T10:00:00Z",
    "backend_pid": 41377
  }
}
```

The `/mtree/build`, `/mtree/update`, `/mtree/diff` and `/mtree/teardown-table` requests take their tables before they answer and keep them until the task ends. A `/mtree/teardown` request without `force` checks before it answers that no other mtree command works on the nodes, and while its task runs other mtree commands stop.

## Task status

`GET /api/v1/tasks/{task_id}`

Returns the current task status. Status values are: `PENDING`, `RUNNING`, `COMPLETED`, `FAILED`.

```json
{
  "task_id": "uuid",
  "task_type": "TABLE_DIFF",
  "status": "COMPLETED",
  "cluster": "my-cluster",
  "schema": "public",
  "table": "customers",
  "repset": "",
  "started_at": "2025-01-01T10:00:00Z",
  "finished_at": "2025-01-01T10:02:12Z",
  "time_taken": 132.5,
  "task_context": {
    "diff_summary": {
      "...": "..."
    }
  }
}
```

Notes:

- `task_context` is task-specific and may include summaries, counts, or error details. For a `table-diff` or `table-rerun` that found differences it includes `diff_result_dir`, the path of the result directory on the server. A task that compares many tables, such as `schema-diff`, `repset-diff` and a `table-diff` of a partitioned table, includes `diff_result_dirs`, the paths of the result directories of the tables that differ, and `tables_missing`, the number of tables that some nodes do not have. An `mtree table-diff` also includes `diff_file`, with the same path. A `spock-diff` includes `diff_file`, the path of its own output file.
- Diff and report files are written on the server filesystem; the HTTP API does not expose file download endpoints.

## Endpoints

### POST /api/v1/table-diff

Compares a table between nodes. If the tables differ, writes a diff result directory on the server; a JSON or HTML report is optional (`output`). For a partitioned table or a table with child tables, the task compares [each table of the tree](commands/diff/table-diff.md#partitioned-tables-and-inheritance), and each table that differs has its own result directory.

Request body:

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| `cluster` | string | no | Defaults to `default_cluster` from `ace.yaml`. |
| `table` | string | yes | `schema.table`. |
| `dbname` | string | no | Overrides DB name from config. |
| `nodes` | array[string] | no | Defaults to `"all"`. |
| `block_size` | int | no | Defaults to `table_diff.diff_block_size` or `10000`. |
| `concurrency_factor` | float | no | CPU ratio (0.0–4.0). Defaults to `table_diff.concurrency_factor` or `0.5`. |
| `compare_unit_size` | int | no | Deprecated: no longer used. ACE accepts it and writes a warning. |
| `max_diff_rows` | int64 | no | Approximate limit of the differing rows of all node pairs together. Defaults to `table_diff.max_diff_rows` or `0` (no limit). |
| `max_html_rows` | int64 | no | Maximum number of rows for each node pair in the HTML report. Defaults to `table_diff.max_html_rows` or `10000`. |
| `max_html_value_length` | int64 | no | Maximum number of characters of a value in the HTML report. Defaults to `table_diff.max_html_value_length` or `1024`. |
| `max_connections` | int | no | Connections per node for each `table-diff` task; a value that is set is a strict limit for the whole task. `0` or missing takes, in this order, `max_connections.nodes.<cluster>.<node>` or `max_connections.default` from `ace.yaml`, then `table_diff.max_connections`; if none is set, the task opens 8 for cutting and hashing, and the comparison can open more. |
| `block_timeout` | int | no | Seconds for one query on one block. `0` means no limit. Defaults to `table_diff.block_timeout` or `60`. |
| `run_timeout` | int | no | Seconds for the diff of one table. `0` means no limit. Defaults to `table_diff.run_timeout` or `0`. |
| `slicer` | string | no | How to cut a table into blocks: `auto`, `cutter` or `sample`. Defaults to `table_diff.slicer` or `auto`. |
| `table_filter` | string | no | SQL `WHERE` predicate (without `WHERE`). |
| `against_origin` | string | no | Compare only the rows with this replication origin: a Spock node name or ID. |
| `until` | string | no | Compare only the rows with a commit timestamp up to this one (RFC3339). |
| `output` | string | no | Report to write next to the result directory: `none` (default), `json` or `html`. |
| `override_block_size` | bool | no | Bypass block-size guardrails. |
| `quiet` | bool | no | Suppress progress output. |

Example:

```sh
curl --cert client.crt --key client.key --cacert ca.crt \
  https://ace-host:5000/api/v1/table-diff \
  -H 'Content-Type: application/json' \
  -d '{
    "cluster": "my-cluster",
    "table": "public.customers",
    "nodes": ["n2","n3"],
    "table_filter": "region = '\''us-east'\''"
  }'
```

### POST /api/v1/table-rerun

Re-runs a diff from an existing diff result.

Request body:

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| `cluster` | string | no | Defaults to `default_cluster`. |
| `diff_file` | string | yes | Path of the diff result directory, or of the JSON report next to it, on the server filesystem. |
| `dbname` | string | no | Overrides DB name from config. |
| `nodes` | array[string] | no | Defaults to `"all"`. |
| `output` | string | no | Report to write next to the new result directory: `none` (default), `json` or `html`. |
| `run_timeout` | int | no | Seconds for the whole rerun. `0` means no limit. Defaults to `table_diff.run_timeout` or `0`. |
| `quiet` | bool | no | Suppress output. |

### POST /api/v1/table-repair

Repairs table inconsistencies using a diff result.

Request body:

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| `cluster` | string | no | Defaults to `default_cluster`. |
| `table` | string | yes | `schema.table`. |
| `dbname` | string | no | Overrides DB name from config. |
| `nodes` | array[string] | no | Defaults to `"all"`. |
| `diff_file` | string | yes | Path of the diff result directory, or of the JSON report next to it, on the server filesystem. |
| `repair_plan` | string | no | Repair plan file path on the server. |
| `source_of_truth` | string | no | Required, except with `fix_nulls`, `bidirectional` or `repair_plan`, or with `recovery_mode` for the result of a diff with `against_origin`. |
| `quiet` | bool | no | Suppress output. |
| `dry_run` | bool | no | Generate plan without applying changes. |
| `insert_only` | bool | no | Only insert the rows that the target does not have; no updates, no deletes. |
| `upsert_only` | bool | no | Insert the rows that the target does not have and update the rows that differ; no deletes. |
| `fire_triggers` | bool | no | Use `session_replication_role=local`. |
| `generate_report` | bool | no | Write a JSON report. |
| `fix_nulls` | bool | no | Fill NULLs using peer values. |
| `bidirectional` | bool | no | Insert on each node the rows that only the other node has. |
| `recovery_mode` | bool | no | Repair the result of a diff with `against_origin`. See the note below. Default: `false` |
| `preserve_origin` | bool | no | Write the repaired rows with the replication origin and commit timestamp of the source rows, where possible. See the note below. Default: `false` |

Notes:

- The result of a `table-diff` with `against_origin` can be repaired only with `recovery_mode`. It works as the `--recovery-mode` flag of the CLI, also when the request has no `source_of_truth`: see [Recovery-mode behavior](commands/repair/table-repair.md#recovery-mode-behavior).
- The client certificate CN must be the name of a DB role, and the role of ACE must be a member of it. [The database role of ACE](configuration.md#the-database-role-of-ace) lists the rights that the role of the client needs.
- `preserve_origin` works as the `--preserve-origin` flag of the CLI. The section "Preserving replication origin" of [table-repair](commands/repair/table-repair.md) describes which rows keep their origin and commit timestamp.
- Each row operation must change exactly one row, and a failed row rolls back its command of up to 1000 rows. If any row was not applied, the task status is `FAILED`; the repair report (`generate_report`) lists the failed rows. See [How repair applies the changes](commands/repair/table-repair.md#how-repair-applies-the-changes).
- Unless `dry_run` is set, the request takes the table on the nodes of the repair before it answers, and the task keeps it until it ends. A request with `dry_run` takes nothing. If another repair has a claim on the table on one of these nodes and at least one of the two claims can change rows there, the answer is `409 Conflict` with `"error": "table_busy"`, as for the mtree requests above, and no task starts (see [One repair of a table at a time](commands/repair/table-repair.md#one-repair-of-a-table-at-a-time)).

### POST /api/v1/spock-diff

Diffs Spock metadata across nodes.

Request body:

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| `cluster` | string | no | Defaults to `default_cluster`. |
| `dbname` | string | no | Overrides DB name from config. |
| `nodes` | array[string] | no | Defaults to `"all"` (must resolve to 2+ nodes). |
| `output` | string | no | `json` (default). |

### POST /api/v1/schema-diff

Diffs all tables in a schema or compares schema DDL only.

Request body:

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| `cluster` | string | no | Defaults to `default_cluster`. |
| `schema` | string | yes | Schema name. |
| `dbname` | string | no | Overrides DB name from config. |
| `nodes` | array[string] | no | Defaults to `"all"`. |
| `skip_tables` | string | no | Comma-separated list. |
| `skip_file` | string | no | File path (server-side). |
| `ddl_only` | bool | no | Compare schema objects only. |
| `compare` | string | no | `data` (default) compares the rows of each table. `structure` compares the columns, keys and constraints; the task record then has the result in `divergence` and `exit_code`. |
| `block_size` | int | no | Defaults to `table_diff.diff_block_size` or `10000`. |
| `concurrency_factor` | float | no | CPU ratio (0.0–4.0). Defaults to `table_diff.concurrency_factor` or `0.5`. |
| `compare_unit_size` | int | no | Deprecated: no longer used. ACE accepts it and writes a warning. |
| `max_connections` | int | no | Connections per node for each `table-diff` task; a value that is set is a strict limit for the whole task. `0` or missing takes, in this order, `max_connections.nodes.<cluster>.<node>` or `max_connections.default` from `ace.yaml`, then `table_diff.max_connections`; if none is set, the task opens 8 for cutting and hashing, and the comparison can open more. |
| `block_timeout` | int | no | Seconds for one query on one block. `0` means no limit. Defaults to `table_diff.block_timeout` or `60`. |
| `run_timeout` | int | no | Seconds for the diff of one table. `0` means no limit. Defaults to `table_diff.run_timeout` or `0`. |
| `slicer` | string | no | How to cut a table into blocks: `auto`, `cutter` or `sample`. Defaults to `table_diff.slicer` or `auto`. |
| `table_filter` | string | no | SQL `WHERE` predicate (without `WHERE`) for every table. A table that does not have a column of the predicate cannot be compared. |
| `output` | string | no | Report to write next to the result directory: `none` (default), `json` or `html`. |
| `override_block_size` | bool | no | Bypass block-size guardrails. |
| `quiet` | bool | no | Suppress output. |

### POST /api/v1/repset-diff

Diffs all tables in a replication set.

Request body:

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| `cluster` | string | no | Defaults to `default_cluster`. |
| `repset` | string | yes | Replication set name. |
| `dbname` | string | no | Overrides DB name from config. |
| `nodes` | array[string] | no | Defaults to `"all"`. |
| `skip_tables` | string | no | Comma-separated list. |
| `skip_file` | string | no | File path (server-side). |
| `block_size` | int | no | Defaults to `table_diff.diff_block_size` or `10000`. |
| `concurrency_factor` | float | no | CPU ratio (0.0–4.0). Defaults to `table_diff.concurrency_factor` or `0.5`. |
| `compare_unit_size` | int | no | Deprecated: no longer used. ACE accepts it and writes a warning. |
| `max_connections` | int | no | Connections per node for each `table-diff` task; a value that is set is a strict limit for the whole task. `0` or missing takes, in this order, `max_connections.nodes.<cluster>.<node>` or `max_connections.default` from `ace.yaml`, then `table_diff.max_connections`; if none is set, the task opens 8 for cutting and hashing, and the comparison can open more. |
| `block_timeout` | int | no | Seconds for one query on one block. `0` means no limit. Defaults to `table_diff.block_timeout` or `60`. |
| `run_timeout` | int | no | Seconds for the diff of one table. `0` means no limit. Defaults to `table_diff.run_timeout` or `0`. |
| `slicer` | string | no | How to cut a table into blocks: `auto`, `cutter` or `sample`. Defaults to `table_diff.slicer` or `auto`. |
| `table_filter` | string | no | SQL `WHERE` predicate (without `WHERE`) for every table. A table that does not have a column of the predicate cannot be compared. |
| `output` | string | no | Report to write next to the result directory: `none` (default), `json` or `html`. |
| `override_block_size` | bool | no | Bypass block-size guardrails. |
| `quiet` | bool | no | Suppress output. |

### POST /api/v1/mtree/init

Initializes Merkle tree metadata for the cluster.

Request body:

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| `cluster` | string | no | Defaults to `default_cluster`. |
| `dbname` | string | no | Overrides DB name from config. |
| `nodes` | array[string] | no | Defaults to `"all"`. |
| `quiet` | bool | no | Suppress output. |

### POST /api/v1/mtree/teardown

Stops CDC and drops the publication, the replication slot and the schema of ACE with all its objects on every selected node, as `mtree teardown` does.

Request body: same as `/mtree/init`, and:

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| `force` | bool | no | Remove the trees without the look for other mtree commands, even if they work on the nodes. Defaults to `false`. |

### POST /api/v1/mtree/teardown-table

Removes Merkle tree metadata for a specific table.

Request body:

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| `cluster` | string | no | Defaults to `default_cluster`. |
| `table` | string | yes | `schema.table`. |
| `dbname` | string | no | Overrides DB name from config. |
| `nodes` | array[string] | no | Defaults to `"all"`. |
| `quiet` | bool | no | Suppress output. |

### POST /api/v1/mtree/build

Builds Merkle tree blocks for a table.

Request body:

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| `cluster` | string | no | Defaults to `default_cluster`. |
| `table` | string | yes | `schema.table`. |
| `dbname` | string | no | Overrides DB name from config. |
| `nodes` | array[string] | no | Defaults to `"all"`. |
| `block_size` | int | no | Defaults to `10000`. |
| `max_cpu_ratio` | float | no | Defaults to `0.5`. |
| `max_connections` | int | no | Max DB connections per node (at least 3). Defaults to `mtree.max_connections`, or derived from `max_cpu_ratio`. |
| `override_block_size` | bool | no | Bypass block-size guardrails. |
| `analyse` | bool | no | Run `ANALYZE` on the table on every node before the build. A failure stops the build. |
| `write_ranges` | bool | no | Persist computed ranges. |
| `ranges_file` | string | no | File path for reading/writing ranges. |
| `quiet` | bool | no | Suppress output. |

### POST /api/v1/mtree/update

Updates Merkle tree blocks for a table.

Request body:

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| `cluster` | string | no | Defaults to `default_cluster`. |
| `table` | string | yes | `schema.table`. |
| `dbname` | string | no | Overrides DB name from config. |
| `nodes` | array[string] | no | Defaults to `"all"`. |
| `max_cpu_ratio` | float | no | Defaults to `0.5`. |
| `max_connections` | int | no | Max DB connections per node (at least 2). Defaults to `mtree.max_connections`, or derived from `max_cpu_ratio`. |
| `rebalance` | bool | no | Rebalance small blocks. |
| `quiet` | bool | no | Suppress output. |

### POST /api/v1/mtree/diff

Diffs Merkle tree blocks for a table.

Request body:

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| `cluster` | string | no | Defaults to `default_cluster`. |
| `table` | string | yes | `schema.table`. |
| `dbname` | string | no | Overrides DB name from config. |
| `nodes` | array[string] | no | Defaults to `"all"`. |
| `max_cpu_ratio` | float | no | Defaults to `0.5`. |
| `max_connections` | int | no | Max DB connections per node (at least 2). Defaults to `mtree.max_connections`, or derived from `max_cpu_ratio`. |
| `output` | string | no | Report to write next to the result directory: `none` (default), `json` or `html`. |
| `skip_update` | bool | no | Skip CDC/update step. |
| `quiet` | bool | no | Suppress output. |
