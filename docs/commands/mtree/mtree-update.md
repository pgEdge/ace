# mtree update

Manually applies changes to a table’s Merkle tree (also supports rebalancing).

The command holds the table while it runs. If another ACE command holds it, the command does nothing and stops with exit code `4` (see [One command at a time on a table](index.md#one-command-at-a-time-on-a-table)).

## Usage
```
./ace mtree update [flags] [cluster_name] <schema.table_name>
```

## Arguments

- `[cluster_name]` — Optional; overrides `default_cluster`.
- `schema` is the name of the schema in which a table resides.
- `table_name` is the name of the table.


## Flags

| Flag | Alias | Description | Default |
|------|-------|-------------|---------|
| `--dbname` | `-d` | Database name |  |
| `--nodes` | `-n` | Nodes to include (comma or `all`) | `all` |
| `--max-cpu-ratio` | `-m` | Share of this host's CPUs to use as parallel workers per node | `0.5` |
| `--max-connections` | `-M` | Maximum database connections per node (`0` = use `mtree.max_connections`, else derive from `--max-cpu-ratio`) | `0` |
| `--rebalance` | `-l` | Merge small blocks to rebalance | `false` |
| `--skip-cdc` | `-U` | Skip CDC processing (only rehash dirty blocks) | `false` |
| `--cdc-timeout` |  | Seconds to drain CDC before giving up (`0` = use `cdc_processing_timeout` / default) | `0` |
| `--quiet` | `-q` | Log only warnings and errors, and show no progress bar | `false` |
| `--debug` | `-v` | Debug logging | `false` |

## Hash version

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

## Leaf bound types

The tree stores the bounds of its leaves with the type and the collation of
each primary key column, so that every comparison of a key with a bound
follows the order of the primary key index. `mtree update` and
`mtree table-diff` compare the bound columns of the tree with the key
columns on every node, and stop with an error when they differ, before they
apply CDC changes or change the tree. The bound columns differ on a tree
built by an earlier ACE for a key column with a collation other than the
default one, a domain key, a `char(n)` or a `bit(n)` key. Run
`mtree teardown-table` and `mtree build` for such a table. A change of the
key itself, such as another type, collation or order of the key columns,
makes the tree not valid before this check (see
[Changes of the table](#changes-of-the-table)).

## Changes of the table

`mtree update` and `mtree table-diff` first run the same checks of the table
as `mtree build`: the table exists, has a primary key, and has the same
columns and key on all nodes. If one of these checks fails, for example
because the primary key was dropped or changed on only one node, the command
stops with that error and does not change the tree state. When these checks
and the checks of the metadata pass, and before any CDC work, the command
compares the table on each node with what the tree recorded at
`mtree build`:

- A change of the primary key or of the replica identity makes the tree not
  valid: other key columns, the same columns in another order, another type,
  typmod or collation of a key column, a key column dropped and added again
  (it gets a new attribute number), another replica identity, or a primary
  key that became `DEFERRABLE` under `REPLICA IDENTITY DEFAULT`. The leaves
  were cut in the order of the old key, so the tree cannot be used. The
  command marks the tree as not valid on that node and stops with an error
  that says what changed. Every later `mtree update` and `mtree table-diff`
  stops with the same error until you run `mtree build`. `mtree build`
  accepts the table only if it meets the rules in
  [Replica identity](mtree-build.md#replica-identity) on every node; it
  checks them and says what is wrong.
- A change of the other columns (a new, dropped or renamed column, another
  type or typmod) keeps the tree valid, but its leaf hashes are stale: for
  example, a type change can round the stored values without any row change
  in the CDC stream. `mtree update`
  then computes all leaf hashes of that node again and records the new
  columns.
- A rewrite of the table has the same effect, also when the definition is
  the same as at the last run: for example, a type change that rounds the
  values and a second type change that brings back the old type. The
  command finds a rewrite by the file that stores the table, so a rewrite
  that keeps the values, such as `VACUUM FULL` or `CLUSTER`, also makes
  `mtree update` compute all leaf hashes of that node again.
- A metadata table of an earlier release has no place for this record and
  is refused, as [Hash version](#hash-version) says.

If the table has no usable replica identity any more, `UPDATE` and `DELETE`
on the table fail while it is in the CDC publication. This is the case when
the replica identity is `NOTHING`, when it is `DEFAULT` and the primary key
was dropped, or when it is `USING INDEX` and that index was dropped. This
failure comes from PostgreSQL and is separate from the tree state. ACE does
not change the publication on its own. If the primary key was dropped, add
it again first. Then set a replica identity that `mtree build` accepts, with
the same mode on all nodes, and run `mtree build`. Or run
`mtree teardown-table` to remove the table from the publication.

## Example

```sh
./ace mtree update --rebalance --dbname=mydatabase my-cluster public.my_table
```
