# mtree update

Manually applies changes to a table’s Merkle tree (also supports rebalancing).

The command holds the table while it runs. If another ACE command holds it, the command does nothing and stops with exit code `4` (see [One command at a time on a table](index.md#one-command-at-a-time-on-a-table)).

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
`mtree build` for each table. If the schema of ACE has no mark of
`mtree init`, as after an upgrade from a release that did not mark it, both
commands refuse it: first remove the objects of that release, as the
[mtree init](mtree-init.md) page says. When the stored version is newer, the
tree was written by a newer ACE: `mtree update` and `mtree table-diff` stop
with an error and change nothing. Use the newer ACE, or rebuild the tree
with `mtree build`. ACE does not support a tree that holds hashes of two
algorithms, so to go back to an older ACE, run `mtree build` of that version
first.

When the nodes now need another basis encoding (for example, a node with
another database encoding joined the cluster), `mtree update` computes all
leaf hashes again. `mtree table-diff` runs the same update before it
compares the trees, so it computes the same leaves again.

ACE selects the basis encoding from the nodes of the command (`--nodes`),
not from all nodes of the cluster. When the nodes have different database
encodings, another set of nodes can need another basis: two `LATIN1` nodes
give `LATIN1`, and one of them with a `UTF8` node gives `UTF8`. After each
such change, `mtree update` and `mtree table-diff` compute all leaf hashes
of the tree again. Run the mtree commands of a table with the same set of
nodes.

**Leaf bound types**

The tree stores the bounds of its leaves with the type and the collation of
each primary key column, so that every comparison of a key with a bound
follows the order of the primary key index. `mtree update` and
`mtree table-diff` compare the bound columns of the tree with the key
columns on every node, and stop with an error when they differ, before they
apply CDC changes or change the tree. The bound columns differ on a tree
built by an earlier ACE for a key column with a collation other than the
default one, a domain key, a `char(n)` or a `bit(n)` key, after a change of
the cast type or the collation of a key column, and after a change of the
order of the columns of a composite key. The cast type is the type without a
type modifier, and for a domain its base type, so a change from one domain
to another domain over the same type and collation keeps the tree. Run
`mtree teardown-table` and `mtree build` for such a table.

**Example**

```sh
./ace mtree update --rebalance --dbname=mydatabase my-cluster public.my_table
```
