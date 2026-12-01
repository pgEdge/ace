# mtree teardown

Stops CDC and drops, on every node, the publication, the replication slot, the CDC metadata, every Merkle tree listed in the metadata table with its key type, the metadata table and the `bytea_xor` function. Then it drops the schema if it is empty. A schema that holds other objects stays, and ACE writes a warning that names them. A tree table that the metadata table does not list, for example after a failed build, stays too.

**Usage**

```
./ace mtree teardown [flags] [cluster]
```

**Arguments**

- `[cluster]` — Optional; overrides `default_cluster`.

**Flags**

| Flag | Alias | Description | Default |
|------|-------|-------------|---------|
| `--dbname` | `-d` | Database name |  |
| `--nodes` | `-n` | Nodes to include (comma or `all`) | `all` |
| `--quiet` | `-q` | Suppress output | `false` |
| `--debug` | `-v` | Debug logging | `false` |

**Example**

```sh
./ace mtree teardown --dbname=mydatabase my-cluster
```
