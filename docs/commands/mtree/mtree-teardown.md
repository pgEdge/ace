# mtree teardown

Stops CDC and, on every node of the command (`--nodes`), drops the publication and the replication slot that `mtree init` created, then the schema of ACE (`mtree.schema`) with `CASCADE`. Every Merkle tree with its key type, the metadata tables and the `bytea_xor` function go with the schema, and so does any other object in the schema or any object that depends on one of them. Teardown drops the publication and the slot named in `ace.yaml` and the ones recorded in the schema, if they differ. These names must belong to ACE only. If a process still uses such a slot, teardown stops that process when the role of ACE may signal it, and fails otherwise (see [The database role of ACE](../../configuration.md#the-database-role-of-ace)). A schema that `mtree init` did not create is refused: teardown stops with an error and changes nothing on that node.

Before it changes any node, teardown looks for other mtree commands on every node of the command, by the `application_name` of their sessions. If one works there, also a first build of a table that has no tree yet or `mtree listen`, teardown does nothing and stops with exit code `4`. While a teardown without `--force` runs, other mtree commands stop with exit code `4` (see [One command at a time on a table](index.md#one-command-at-a-time-on-a-table)). With `--force`, teardown does not look: it removes the schema even while other commands work with it, and these commands then fail.

Teardown changes only the nodes. It removes the marks of the spool with the ACE schema, but not the spool files that `mtree listen` keeps in `mtree.cdc.spool_dir` (see [mtree listen](mtree-listen.md)): they are on the ACE host where the listener ran, and teardown can run on another host. After teardown these files are of no use, because their trees are gone. The next `mtree listen`, `mtree update` or `mtree table-diff` that reads them removes them; you can also remove the subdirectory `<slot>/<system identifier>/<node>` of such a node yourself after every ACE process that drains its slot has stopped.

**Usage**

```
./ace mtree teardown [flags] [cluster]
```

**Arguments**

- `[cluster]` — Optional; overrides `default_cluster`.

**Flags**

| Flag | Alias | Description | Default |
|------|-------|-------------|---------|
| `--force` |  | Do not look for other mtree commands: remove the trees even if they work on the nodes | `false` |
| `--dbname` | `-d` | Database name |  |
| `--nodes` | `-n` | Nodes to include (comma or `all`) | `all` |
| `--quiet` | `-q` | Log only warnings and errors | `false` |
| `--debug` | `-v` | Debug logging | `false` |

**Example**

```sh
./ace mtree teardown --dbname=mydatabase my-cluster
```
