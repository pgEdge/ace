# mtree teardown-table

Removes all database objects associated with a table’s Merkle tree (tree data, metadata) and removes the table from the publication.

The command holds the table while it runs. If another ACE command holds it, the command does nothing and stops with exit code `4` (see [One command at a time on a table](index.md#one-command-at-a-time-on-a-table)).

**Usage**

```
./ace mtree teardown-table [flags] [cluster] <schema.table>
```

**Arguments**

- `[cluster]` — Optional; overrides `default_cluster`.

**Flags**

| Flag | Alias | Description | Default |
|------|-------|-------------|---------|
| `--dbname` | `-d` | Database name |  |
| `--nodes` | `-n` | Nodes to include (comma or `all`) | `all` |
| `--quiet` | `-q` | Log only warnings and errors | `false` |
| `--debug` | `-v` | Debug logging | `false` |

**Example**

```sh
./ace mtree teardown-table --dbname=mydatabase my-cluster public.my_table
```
