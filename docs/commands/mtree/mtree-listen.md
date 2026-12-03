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

While it runs, `mtree listen` holds every table that CDC tracks on the nodes of the command (see [One command at a time on a table](index.md#one-command-at-a-time-on-a-table)). `mtree update`, `mtree build` and `mtree teardown-table` of such a table stop with the error of a busy table and exit code `4`: stop `mtree listen` before you run them. `mtree table-diff` runs next to `mtree listen`: it compares the trees that `mtree listen` keeps, without its own CDC drain; the same section says when its result is incomplete. Stop `mtree listen` first only when you need a diff with its own CDC drain. If one of the tracked tables is busy when `mtree listen` starts, it does not start. When CDC starts to track a table while `mtree listen` runs, for example after `mtree build` of a new table, `mtree listen` holds that table at once. `mtree teardown` stops while `mtree listen` runs.

`mtree listen` runs one listener for each node. A lost connection is not an error: the listener connects again. When the listener of a node stops with an error, for example on a change that it cannot apply to the tree, `mtree listen` stops the listeners of all nodes and exits with this error and a non-zero exit code. The replication slot of each node keeps its position, so the next `mtree listen` or `mtree update` continues from the same place. A stop by Ctrl+C or `SIGTERM` is a normal exit.
