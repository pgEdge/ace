# Merkle Tree Commands

!!! info

    ACE Merkle trees are introduced as an experimental optimisation in pgEdge Distributed Postgres. Evaluate this feature carefully before enabling in production.

Merkle trees provide a highly efficient method for verifying data consistency between nodes in a distributed system. By comparing cryptographic hashes of data ranges (leaf nodes) and their parent hashes up to a single root hash, ACE can quickly determine if tables are in sync without transferring and comparing the entire dataset. This dramatically reduces network traffic and computational load, making it ideal for verifying very large tables.

### When to Use Merkle Trees

Merkle trees are most beneficial when:

-   **Verifying Large Tables**: They are significantly faster than a full `table-diff` for tables with millions or billions of rows, as the amount of data exchanged is minimal.
-   **Frequent, Low-Impact Checks**: If you need to run consistency checks frequently, the lightweight nature of a Merkle tree diff is less impactful on system performance than repeated full data scans.
-   **Detecting Small Divergences**: They excel at quickly confirming that tables are identical or identifying that a small number of rows have diverged.

### Performance Considerations

While powerful, Merkle trees are not always the optimal solution. A traditional `table-diff` may be more performant in scenarios where:

-   **A high percentage of rows have diverged**: If a large portion of a table is out of sync, the Merkle tree comparison will identify differences in many branches, and the follow-up process to find the exact differing rows can be less efficient than a direct, full table scan.
-   **Tables are small**: For small tables, the overhead of building and maintaining Merkle trees can be greater than the time it takes to perform a quick `table-diff`.

### Using Merkle Trees

You must perform two setup steps before using Merkle trees effectively. The first command creates the ACE schema, the helper function, and the change-tracking publication and replication slot that Merkle trees use:

`./ace mtree init cluster_name`

The second command builds the Merkle tree of the target table on each node and adds the table to the publication:

`./ace mtree build cluster_name schema.table_name`

Building the per-table Merkle tree is typically a one-time operation. After that, ACE tracks changes and updates the tree automatically during diffs (or via `mtree listen` / `mtree update`).

ACE finds the leaf of a changed row by its primary key, so the replica identity of the table must be its primary key: `REPLICA IDENTITY DEFAULT`, or `USING INDEX` on an index with exactly the columns of the primary key and no other columns. With another replica identity, for example `FULL`, change tracking stops with an error, also when the table has only primary key columns.

Like logical replication, Merkle tree change tracking does not follow schema changes. A tree is built for the primary key that the table has at build time, and a change of the primary key columns (a rename, a drop, a new type or a new primary key) makes the tree invalid. ACE checks only that the replica identity columns of each change have the names of the primary key columns now, so it does not detect every such change. A change of the table that is made before the primary key change must not wait in the replication slot after the primary key change. To change the primary key columns of a table with a tree:

1. Stop `mtree listen` and any other mtree command on the nodes, so that no other consumer holds the replication slot of a node.
2. Pause writes to the table.
3. Run `mtree update`. Check that its summary lists no skipped nodes (`cdc_skipped_nodes`); if a node is skipped, run `mtree update` again.
4. Change the primary key columns.
5. Build the tree again with `mtree build`, which replaces the old tree.
6. Resume writes to the table and start `mtree listen` again.

If a table is dropped or renamed while its changes still wait in the replication slot, change tracking skips the changes made under the old name and logs a warning: no table has this name now, so the tree with this name has no table to compare with. After a rename, build the tree under the new name. A table that is created again with the old name is a new table, and its tree must be built again too.

If change tracking stops with an error about the replica identity of a change (`FULL`, or columns that are not the primary key columns), the changes with this identity stay in the replication slot, and change tracking stops at them again. To recover:

1. Make the replica identity of the table its primary key, if it is not: `REPLICA IDENTITY DEFAULT`, or `USING INDEX` on an index with exactly the columns of the primary key. Otherwise the new slot gets changes with the wrong identity again.
2. Stop `mtree listen` and any other mtree command on the nodes.
3. Run `mtree teardown`, then `mtree init`.
4. Run `mtree build` for every table that had a tree before the teardown. `mtree teardown` drops the slot and the list of tracked tables, so a table that you do not build again is no longer tracked, and its tree does not get later changes.

Because Merkle mode is designed for very large tables, ACE uses probabilistic estimates (row counts, primary key ranges, etc.). For best results, ensure your table has fresh statistics with the Postgres `ANALYZE` command. You can pass `--analyse=true` during build, but on very large tables you may prefer to run `ANALYZE` manually at a more convenient time.

Then, invoke ACE to compare Merkle trees across nodes and write the diff result directory (add `--output json` or `--output html` for a report):

`./ace mtree table-diff cluster_name schema.table_name`

Finally, you can use the diff file to initiate table repair with the ACE [table-repair](../repair/table-repair.md) command:

`./ace table-repair --diff-file=<diff-file-from-mtree-diff> --source-of-truth=n1 cluster_name schema.table_name`

!!! note

    Running `mtree listen` keeps the trees current between runs; every `mtree table-diff` also performs an on-demand update before comparing.

While `mtree listen` runs, it holds every table that CDC tracks (see [One command at a time on a table](#one-command-at-a-time-on-a-table)). `mtree build` and `mtree teardown-table` of such a table stop with an error. `mtree update` and `mtree table-diff` still run: on each node where `mtree listen` holds the table, they do not read the slot and work on the tree that `mtree listen` keeps. While they write the hashes of the tree, `mtree listen` keeps the changes of the table in a spool file (see [mtree listen](mtree-listen.md)). [One command at a time on a table](#one-command-at-a-time-on-a-table) says when its result is incomplete.

Each node has a single replication slot shared across all of its Merkle trees, and PostgreSQL allows only one active consumer per slot. The bounded CDC drain of a node changes the trees of all tables that CDC tracks there, so the drain takes all these tables for its time. When another mtree command holds one of them, for example a build or an update of another table, or when another consumer holds the slot of the node, for example an `mtree listen` of an earlier ACE release, ACE skips the CDC catch-up of that node and compares against the tree already maintained on that node. A warning is printed, the skipped nodes are listed in the diff summary (`cdc_skipped_nodes`), and the result is best-effort: it may omit changes newer than the last apply, so divergence can be under-reported. Such a diff exits with code `3` (incomplete), and its task context in the HTTP API has `"incomplete": true`. Two diffs or updates of different tables that run at the same time on one node hold each other's table, so both skip the drain of that node and nothing reads the slot while they overlap. A diff that performs its own bounded CDC drain on every node is current up to the end of that drain; changes that the application writes later are not in it. To get such a diff, run mtree commands of one node one after another: make sure that no other mtree command runs on the node, then run the diff again. For a result that is also current at the end of the comparison, the application must not write to the table from the drain to the end of the diff.

Because the replication slot is shared, the bounded CDC drain that runs before a
diff or update processes the pending changes for **all** Merkle-tracked tables on
that node, not just the table named on the command line. For the other tables this
only records which of their tree blocks are now stale (marks them dirty); it never
recomputes their hashes. Each table's dirty blocks are rehashed when that table is
next the target of an `mtree table-diff`, `mtree update`, or `mtree listen` apply,
so a table-diff on one table may slightly speed up, but never slow down or alter,
a later diff of another table.

When a single bounded drain encounters a very large number of row updates for one table (by default more than ~1% of its rows), ACE marks that table's whole Merkle tree dirty instead of tracking each update individually, and the next tree update for that table recomputes its leaf hashes in bulk. This is much faster for heavily-updated tables, with no effect on diff correctness (inserts and deletes are always tracked individually, so block structure maintenance is unaffected). This applies to any tracked table whose updates appear in the drained stream, including tables other than the one being diffed.

### One command at a time on a table

An mtree command takes its table on every node of the command before it does any work. `mtree build`, `mtree update`, `mtree table-diff` and `mtree teardown-table` take the table of the command. `mtree listen` takes every table that CDC tracks, also a table that CDC starts to track while it runs, and keeps them while it runs. The exceptions are `mtree update` and `mtree table-diff`: when one of them finds its table held by `mtree listen`, it goes on without the table on that node. The update works on the tree that `mtree listen` keeps. The diff gives a best-effort result with exit code `3` and `"incomplete": true` in its task context in the HTTP API. With `--skip-cdc` (`skip_update` in the HTTP API) the diff reads the slot on no node in any case, so a table held by `mtree listen` does not make its result incomplete. The CDC drain of `mtree update` and `mtree table-diff` takes all tracked tables of a node for its time, because it changes all their trees; if another command holds a table, the drain of that node is skipped.

`mtree teardown` removes the trees of all tables, so it takes no single table: it stops if any other mtree command works on a node of the command, also one that has not taken its table yet, such as a first build that has just started. While teardown runs, every other mtree command stops, also one that comes to a node after teardown looked at it.

Apart from that exception, a second mtree command that comes to a table that another command holds does nothing. It stops at once with an error, whichever host or interface it comes from. The error names the node, the table and the holder: its command and the PID of its backend, and also its client address and start time when the role of ACE may see them. The exit code is `4`. The HTTP API answers `409 Conflict` with `"error": "table_busy"`. A later retry is the right action.

```
table public.orders is busy on node n1: another ACE process works with the table (mtree update on host 10.0.0.5, started 2026-12-03T10:00:00Z, backend PID 41377). HINT: if that process hangs, stop it with "SELECT pg_terminate_backend(41377)" on node n1
```

On each node, the command keeps one connection for its whole run, with `idle_session_timeout` turned off. The command shows what it takes in the `application_name` of this connection: `ace mtree <command> <claim> <tag>`, for example `ace mtree update w16384 1f2e3d4c`. The claim is `w` and the OID of the table, `w*` for every table that CDC tracks (`mtree listen`, and the CDC drain for its time), or `-` for no table. The tag is new for each run, and the other connections of the command have the same name with the claim `-`. After it sets its claim, the command looks in `pg_stat_activity` for a session of another command whose claim meets its own. Two commands that start at the same time on one table both set their claims before they look, so at least one of them sees the other; both can stop, and a retry then works. The same connection runs the transaction that changes the tree, so it counts in `--max-connections`. When the command ends, it closes its connections, and its claims end with them. If the process of ACE dies, the server ends its sessions, and the claims end too: there is nothing to clean.

A command that finds a claim in its way stops at once. When a command ends, it clears its claim before it closes its connections, so the next command does not find it. The server can show the closed connections for a short time, with the claim `-`. Only `mtree teardown` counts such sessions: when it finds only sessions without a claim, it looks again for up to two seconds before it stops.

If a command takes the table on some nodes but finds it busy on another node, it releases what it took and stops. Commands never wait for each other, so two commands cannot wait for each other forever. Commands on different tables run at the same time.

Limits:

- Only ACE releases that show their claims are protected. An earlier release does not show them and does not check them.
- mtree needs a direct connection to each node, or a pooler in session mode that also carries the replication connection of CDC. A pooler in transaction mode, for example PgBouncer with `pool_mode = transaction`, does not keep the session that shows the claim: the name can show on another server connection, or go away, while the command runs.
- The `application_name` of the mtree commands takes the place of `postgres.application_name` from `ace.yaml` for their connections.
- A session of another program with an `application_name` that starts with `ace mtree ` can make an mtree command stop. Use another name for such programs.
- The claims coordinate ACE commands only. They do not stop DDL of the user on the table while ACE works.
- End the backend of a holder with `pg_terminate_backend` only when its process hangs. A command whose backend was ended can still finish a step on its other connections, for example a CDC drain, while another command already works with the same trees.
- If the connection that shows the claim of `mtree listen` is lost, `mtree listen` stops with an error.
- `table-diff`, `table-rerun`, `repset-diff` and `schema-diff` do not take the table. `table-repair` takes it with claims of its own (see [One repair of a table at a time](../repair/table-repair.md#one-repair-of-a-table-at-a-time)); the mtree commands and `table-repair` do not look at the claims of each other.

`mtree teardown --force` removes the schema of ACE without taking the tables. Commands that work with a tree at that moment then fail.

### Building Merkle Trees in Parallel (for Very Large Tables)

If a table is extremely large (e.g., ~1B rows or ~1 TB), remote building the Merkle tree from a single ACE node can be slowed by network latency. You can parallelize the build (per node) to speed up the process.

On one node, compute ranges and start hashing and writing the ranges to a file:

`./ace mtree build --max-cpu-ratio=1 --write-ranges=true cluster_name schema.table_name`

Then, copy the generated ranges file to other nodes (e.g., with scp).

The file holds each block bound as the text of the key columns, as the server prints the values. Write the file and build the trees with the same version of ACE. A file of an earlier version can be used only for a key of number, boolean, text, date or timestamp types. For another key type, for example `bytea`, `uuid` or `interval`, write the file again: an earlier version wrote such a bound in another form, and a `bytea` bound is then read as other bytes without an error.

On each other node, build using the shared ranges file, targeting only that node:

```bash
./ace mtree build --max-cpu-ratio=1 --nodes=n2 \
--ranges-file=/path/to/ranges-file.txt \
cluster_name schema.table_name
```

Repeat this process on each node in your cluster, using exactly one node per run so ACE doesn’t attempt remote creation from that host.

### Available Commands

Below is a summary of the available `mtree` commands.

-   [`mtree build`](mtree-build.md): Builds a Merkle tree for a table on all nodes.
-   [`mtree init`](mtree-init.md): Initializes database objects needed for Merkle tree operations.
-   [`mtree listen`](mtree-listen.md): Starts a long-running process to listen for changes and auto-update Merkle trees.
-   [`mtree table-diff`](mtree-table-diff.md): Compares Merkle trees of a table across nodes to find inconsistencies.
-   [`mtree teardown`](mtree-teardown.md): Stops CDC and drops the publication, the replication slot and the schema of ACE with all its objects on every selected node.
-   [`mtree teardown-table`](mtree-teardown-table.md): Removes all database objects associated with a single table’s Merkle tree.
-   [`mtree update`](mtree-update.md): Manually applies changes to a table’s Merkle tree.
