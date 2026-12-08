# Best Practices (ACE)

ACE (Active Consistency Engine) helps keep nodes in a pgEdge Distributed Postgres cluster consistent by detecting and repairing drift in data, schema, and Spock configuration.

## General Guidance

**Validate your prerequisites.**

  - Ensure every table has a **primary key** (ACE requires it for block/range partitioning).
  
  - Confirm credentials and connection details in your `pg_service.conf` file.

**Scope deliberately.** Use targeted `schema-diff`, `repset-diff`, or `table-diff` with `--table-filter`/`-F` instead of cluster-wide runs when diagnosing a known issue.

  - **`table-diff`**: Performs a deep dive on a specific table (fastest to iterate).
  
  - **`schema-diff`**: Inventories and compares objects (tables/views/functions/indexes) and optionally run per-table diffs.
  
  - **`repset-diff`**: Sweep all tables in a replication set.
  
  - **`spock-diff`**: Validate Spock metadata across nodes.

**Start safe, then add options.** 

  - Begin with `--quiet`/`-q` off; add `--output html` for human review, or `--output json` for a script. 
  
  - Use `--dry-run`/`-y` when performing repairs.

**Control Resource Use When Possible.** 

  - Adjust `--block-size`, `--max-connections`, and `--concurrency-factor` to match each host’s capacity. For the diff commands, `--max-connections` sets how many connections ACE opens to each node, and a value that you set is a strict limit for the whole task. For Merkle operations, consider lowering or raising `--max-cpu-ratio` as needed, or set `--max-connections` for an absolute cap when ACE runs on a host with far more cores than the database servers.

**Keep your Statistics Fresh.** 

  - Statistics do not change the block size. ACE uses them to choose the anchor node and, when the first primary-key column has a histogram, to split the cutting work into parts at no cost. Without a histogram ACE reads a small `TABLESAMPLE` (a few thousand pages) instead; the log shows which source it used. Run `ANALYZE` on large tables that changed a lot before heavy comparisons.

**Use a Connection Pooler.** 

  - Point ACE at pgBouncer or pgCat for stable, efficient connections.
  - The mtree commands and `table-repair` show which table they work with in the `application_name` of a connection that they keep for the whole run (see [One command at a time on a table](commands/mtree/index.md#one-command-at-a-time-on-a-table)). This needs a direct connection to the node or a pooler in session mode. A pooler in transaction mode, for example PgBouncer with `pool_mode = transaction`, does not keep the session: the name can show on another server connection, or go away, while the command runs.

**Automate checks.**

  - Use `--schedule`/`-S` with `--every=<duration>`/`-e <duration>` for quick loops or configure jobs in `ace.yaml` and run `./ace start`. See [Scheduling ACE Runs](scheduling.md) for examples.


## Adopting a Safe Repair Workflow

It's a good practice to schedule diff jobs (schema/repset/table) during low-traffic windows and after maintenance events.

1. **Detect Differences Often**: Run a diff and review the JSON/HTML report.
2. **Perform a Repair Dry-run**: `table-repair --dry-run` to preview actions.
3. **Perform Conservative Repairs when Possible**: Prefer `--upsert-only` or `--insert-only` on critical tables where deletes are risky.
4. **Use `--fix-nulls` for NULL-only drifts**: When nodes differ only by missing values, cross-fill without picking a single source-of-truth.
4. **Verify the Repair**: `table-rerun` using the original diff to confirm resolution.
5. **Iterate in Batches** if the number of diffs is large, narrow the scope with `--table-filter`/`-F` or segment work by replication set/schema.
