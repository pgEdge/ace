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

You no longer need to stop `mtree listen` before running `mtree table-diff` or
`mtree update`. While `listen` is active, those commands skip their own CDC
drain for the affected node and compare against the tree `listen` maintains
(best-effort freshness). Stop `listen` first only when you need a diff that is
guaranteed current to the present instant.

`mtree listen` runs one listener for each node. A lost connection is not an error: the listener connects again. When the listener of a node stops with an error, for example on a change that it cannot apply to the tree, `mtree listen` stops the listeners of all nodes and exits with this error and a non-zero exit code. The replication slot of each node keeps its position, so the next `mtree listen` or `mtree update` continues from the same place. A stop by Ctrl+C or `SIGTERM` is a normal exit.
