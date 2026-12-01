# mtree update

Manually applies changes to a table’s Merkle tree (also supports rebalancing).

**Usage**
```
./ace mtree update [flags] [cluster_name] <schema.table_name>
```

**Arguments**

- `[cluster_name]` — Optional; overrides `default_cluster`.
- `schema` is the name of the schema in which a table resides.
- `table_name` is the name of the table.


**Flags**

| Flag | Alias | Description | Default |
|------|-------|-------------|---------|
| `--dbname` | `-d` | Database name |  |
| `--nodes` | `-n` | Nodes to include (comma or `all`) | `all` |
| `--max-cpu-ratio` | `-m` | Share of this host's CPUs to use as parallel workers per node | `0.5` |
| `--max-connections` | `-M` | Maximum database connections per node (`0` = use `mtree.max_connections`, else derive from `--max-cpu-ratio`) | `0` |
| `--rebalance` | `-l` | Merge small blocks to rebalance | `false` |
| `--skip-cdc` | `-U` | Skip CDC processing (only rehash dirty blocks) | `false` |
| `--cdc-timeout` |  | Seconds to drain CDC before giving up (`0` = use `cdc_processing_timeout` / default) | `0` |
| `--quiet` | `-q` | Suppress output | `false` |
| `--debug` | `-v` | Debug logging | `false` |

**Hash version**

The metadata of every tree stores the version of the hash algorithm that
computed its leaves and the basis encoding of the hashes. ACE uses only a
tree of its own version. When the stored version is older, an earlier
release built the tree, and ACE does not upgrade it: `mtree update` and
`mtree table-diff` stop with an error and change nothing. Rebuild the tree
with `mtree build`. A metadata table of an earlier release is refused in the
same way; after an upgrade, run `mtree teardown` and `mtree init`, then
`mtree build` for each table. When the stored version is newer, the tree was
written by a newer ACE: `mtree update` and `mtree table-diff` stop with an
error and change nothing. Use the newer ACE, or rebuild the tree with
`mtree build`. ACE does not support a tree that holds hashes of two
algorithms, so to go back to an older ACE, run `mtree build` of that
version first.

When the nodes now need another basis encoding (for example, a node with
another database encoding joined the cluster), `mtree update` computes all
leaf hashes again. `mtree table-diff` runs the same update before it
compares the trees, so it computes the same leaves again.

ACE selects the basis encoding from the nodes of the command (`--nodes`),
not from all nodes of the cluster. When the nodes have different database
encodings, another set of nodes can need another basis: two `LATIN1` nodes
give `LATIN1`, and one of them with a `UTF8` node gives `UTF8`. After each
such change, `mtree table-diff` stops with an error and `mtree update`
computes all leaf hashes of the tree again. Run the mtree commands of a
table with the same set of nodes.

**Example**

```sh
./ace mtree update --rebalance --dbname=mydatabase my-cluster public.my_table
```
