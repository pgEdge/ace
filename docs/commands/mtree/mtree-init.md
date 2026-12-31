# mtree init

Initializes database objects needed for Merkle tree operations on all nodes (schema, metadata tables, publications, logical slots).

`mtree init` creates the schema `mtree.schema` (default `pgedge_ace`), marks it with a comment and gives no privileges on it to other roles. Every Merkle tree object except the publication and the replication slot is in this schema. If the schema already exists without this comment, for example `public`, a schema of your own or the schema of an earlier ACE release, `mtree init` stops with an error and changes nothing on that node. `mtree teardown` drops this schema with `CASCADE`, so do not keep other objects in it and do not create objects that depend on its objects. Connect ACE with a role of its own that applications do not use; see [The database role of ACE](../../configuration.md#the-database-role-of-ace).

`mtree init` runs only on nodes where it did not run before. If the schema of ACE already exists with its comment on a node of the command, `mtree init` finds it in its check at the start and stops with an error before it changes any node: the publication, the replication slot, the list of tracked tables and the trees stay as they were. To start change tracking again from nothing, run `mtree teardown` first; it removes all trees of the node. If two `mtree init` run on one node at the same time, one of them creates the schema and the other one stops with the same error on that node; the nodes that it initialised before that node keep the schema. If `mtree init` fails half way, the node has the schema: run `mtree teardown`, then `mtree init` again.

**Schema of an earlier release.** An earlier release of ACE created its schema without this comment, so `mtree init` refuses it. Clean up on every node before you use the new release:

1. Drop the publication and the replication slot of the earlier release. A slot that stays keeps WAL on the node. `mtree teardown` of the earlier release drops only `ace_mtree_pub` and `ace_mtree_slot`. If `ace.yaml` had other names, or the earlier release is no longer installed, drop them by hand with `DROP PUBLICATION` and `pg_drop_replication_slot()`.
2. Remove the other objects of the earlier release, or drop its schema if only ACE used it. Most of their names start with `ace_`; key types end with `_key_type`, and some releases also created the function `bytea_xor` and an operator `#` on it.
3. If the schema stays, set `mtree.schema` in `ace.yaml` to a new name: `mtree init` uses only a schema that it creates.

**Usage**
```
./ace mtree init [flags] [cluster_name]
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
./ace mtree init --dbname=mydatabase my-cluster
```
