# mtree teardown

Stops CDC and, on every node of the command (`--nodes`), drops the publication and the replication slot that `mtree init` created, then the schema of ACE (`mtree.schema`) with `CASCADE`. Every Merkle tree with its key type, the metadata tables and the `bytea_xor` function go with the schema, and so does any other object in the schema or any object that depends on one of them. Teardown drops the publication and the slot named in `ace.yaml` and the ones recorded in the schema, if they differ. These names must belong to ACE only. If a process still uses such a slot, teardown stops that process when the role of ACE may signal it, and fails otherwise (see [The database role of ACE](../../configuration.md#the-database-role-of-ace)). A schema that `mtree init` did not create is refused: teardown stops with an error and changes nothing on that node.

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
