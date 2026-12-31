# mtree listen

Starts a long-running process to listen for changes and auto-update Merkle trees for tracked tables.

**Usage**

```
./ace mtree listen [flags] [cluster_name]
```

**Arguments**

- `[cluster_name]` — Optional; overrides `default_cluster`.

**Flags**

| Flag | Alias | Description | Default |
|------|-------|-------------|---------|
| `--dbname` | `-d` | Database name |  |
| `--nodes` | `-n` | Nodes to include (comma or `all`) | `all` |
| `--quiet` | `-q` | Log only warnings and errors | `false` |
| `--debug` | `-v` | Debug logging | `false` |

**Example**
```sh
./ace mtree listen --dbname=mydatabase my-cluster
```

While it runs, `mtree listen` holds every table that CDC tracks on the nodes of the command (see [One command at a time on a table](index.md#one-command-at-a-time-on-a-table)). `mtree build` and `mtree teardown-table` of such a table stop with the error of a busy table and exit code `4`: stop `mtree listen` before you run them. `mtree update` and `mtree table-diff` run next to `mtree listen`: on each node where `mtree listen` holds the table, they work on the tree that `mtree listen` keeps, without their own CDC drain; on the other nodes they drain as usual. The same section says when its result is incomplete. Stop `mtree listen` first only when you need a diff with its own CDC drain on every node. If one of the tracked tables is busy when `mtree listen` starts, it does not start. When CDC starts to track a table while `mtree listen` runs, for example after `mtree build` of a new table, `mtree listen` holds that table at once. `mtree teardown` stops while `mtree listen` runs.

`mtree listen` runs one listener for each node. A lost replication connection is not an error: the listener connects again. A lost connection that shows the claim of `mtree listen` on a node stops `mtree listen` with an error, because its tables are no longer held (see [One command at a time on a table](index.md#one-command-at-a-time-on-a-table)). When the listener of a node stops with an error, for example on a change that it cannot apply to the tree, `mtree listen` stops the listeners of all nodes and exits with this error and a non-zero exit code. The replication slot of each node keeps its position, so the next `mtree listen` or `mtree update` continues from the same place. A stop by Ctrl+C or `SIGTERM` is a normal exit.

While `mtree update` or `mtree table-diff` writes the hashes of a tree, it holds a lock of that tree, and `mtree listen` cannot change the tree. `mtree listen` does not wait: it applies the changes of the other tables as usual, and keeps the changes of that table in a file in `mtree.cdc.spool_dir` (see [Configuration](../../configuration.md)). It syncs the file before it confirms the position of these changes to the server, so the position of the replication slot does not wait for the command, and it writes a mark of the tree to the ACE schema on the node. The server can still keep WAL that the slot needs for decoding, for example while an older transaction is open. When the command ends, `mtree listen` applies the kept changes to the tree, and removes the mark and the file. A file that is left when `mtree listen` stops is applied by the next `mtree listen`, or by the CDC drain of the next `mtree update` or `mtree table-diff`, when that command reads the same `mtree.cdc.spool_dir` on the same ACE host. A command that finds the mark but not the file marks all leaves of the tree dirty, so the next `mtree update` computes all hashes of the tree again. Set `spool_dir` to one absolute path for all these commands. When the files reach `mtree.cdc.spool_max_mb`, `mtree listen` waits for the command instead, and the slot keeps WAL for this time. While it waits, it applies no spool file, also not the file of a tree whose lock is already free. The limit is checked before each batch of changes, so the files can grow past it by the data of one batch. A stop of `mtree listen` ends this wait; the changes that wait are not confirmed, and the slot sends them again to the next `mtree listen` or drain.
