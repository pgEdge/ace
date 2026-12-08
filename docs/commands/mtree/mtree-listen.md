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
| `--quiet` | `-q` | Suppress output | `false` |
| `--debug` | `-v` | Debug logging | `false` |

**Example**
```sh
./ace mtree listen --dbname=mydatabase my-cluster
```

While it runs, `mtree listen` holds every table that CDC tracks on the nodes of the command (see [One command at a time on a table](index.md#one-command-at-a-time-on-a-table)). `mtree update`, `mtree build` and `mtree teardown-table` of such a table stop with the error of a busy table and exit code `4`: stop `mtree listen` before you run them. `mtree table-diff` runs next to `mtree listen`: on each node where `mtree listen` holds the table, it compares the tree that `mtree listen` keeps, without its own CDC drain; on the other nodes it drains as usual. The same section says when its result is incomplete. Stop `mtree listen` first only when you need a diff with its own CDC drain on every node. If one of the tracked tables is busy when `mtree listen` starts, it does not start. When CDC starts to track a table while `mtree listen` runs, for example after `mtree build` of a new table, `mtree listen` holds that table at once. `mtree teardown` stops while `mtree listen` runs.

`mtree listen` runs one listener for each node. A lost replication connection is not an error: the listener connects again. A lost connection that shows the claim of `mtree listen` on a node stops `mtree listen` with an error, because its tables are no longer held (see [One command at a time on a table](index.md#one-command-at-a-time-on-a-table)). When the listener of a node stops with an error, for example on a change that it cannot apply to the tree, `mtree listen` stops the listeners of all nodes and exits with this error and a non-zero exit code. The replication slot of each node keeps its position, so the next `mtree listen` or `mtree update` continues from the same place. A stop by Ctrl+C or `SIGTERM` is a normal exit.

While `mtree table-diff` writes the hashes of a tree, it holds a lock of that tree, and `mtree listen` cannot change the tree. `mtree listen` does not wait: it applies the changes of the other tables as usual, and keeps the changes of that table in a file in `mtree.cdc.spool_dir` (see [Configuration](../../configuration.md)). It syncs the file before it confirms the position of these changes to the server, so the position of the replication slot does not wait for the command. The server can still keep WAL that the slot needs for decoding, for example while an older transaction is open. When the command ends, `mtree listen` applies the kept changes to the tree and removes the file. A file that is left when `mtree listen` stops is applied by the next `mtree listen`, or by the CDC drain of the next `mtree update` or `mtree table-diff`, only if that command reads the same `mtree.cdc.spool_dir` on the same ACE host. A command that uses another directory does not see the file, and the slot does not send these changes again, so the tree stays stale. Keep this directory, and run every command that drains the slot with the same value of `spool_dir` and as a user that can read and write it. When `spool_dir` is empty, the directory depends on the user (see [Configuration](../../configuration.md)), so run these commands as the same user. When the files reach `mtree.cdc.spool_max_mb`, `mtree listen` waits for the command instead, and the slot keeps WAL for this time. While it waits, it applies no spool file, also not the file of a tree whose lock is already free.
