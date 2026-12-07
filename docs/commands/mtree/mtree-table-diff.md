# mtree table-diff

Compares Merkle trees of a table across nodes to find inconsistencies.  
By default, updates trees first using CDC.

The command holds the table while it runs, and stops with exit code `4` if another ACE command holds it (see [One command at a time on a table](index.md#one-command-at-a-time-on-a-table)). A running `mtree listen` is the exception: on each node where it holds the table, `table-diff` does not read the slot and compares the tree that `mtree listen` keeps.

On such a node `table-diff` and `mtree listen` both write the tree. `table-diff` hashes each dirty leaf again in a short transaction of its own, which locks the row of this leaf and nothing else, so it does not block `mtree listen` for long and cannot deadlock with it. A change that `mtree listen` applies to a leaf while `table-diff` hashes it leaves the leaf dirty for the next run. On this node `table-diff` does not split or merge leaves and keeps the insert and delete counters of the leaves: a leaf with many inserts stays large and dirty until the next `mtree update` checks it for a split. If the non-key columns of the table changed, the table was rewritten or the basis encoding of the hashes changed, every leaf hash of the node is stale: `table-diff` then stops before the comparison with exit code `3` and asks you to run `mtree update` at a time when `mtree listen` does not hold the table.

The CDC drain of a node changes the trees of all tables that CDC tracks there (the slot is shared across all of a node's Merkle trees). If another mtree command holds one of these tables, for example a build or an update of another table, or if another consumer holds the slot, for example an `mtree listen` of an earlier ACE release, `table-diff` skips the CDC drain for that node (printing a warning) and compares against the already-maintained tree instead of failing. Whenever the drain of a node is skipped, `table-diff` exits with code `3` (incomplete). The comparison is best-effort and
may omit the most recent changes on those nodes, so divergence can be
under-reported; the skipped nodes are listed in the diff summary
(`cdc_skipped_nodes`). If you need the drain, make sure that no other mtree
command runs on the node, so that none holds a tracked table or the slot of
the node, then re-run.

Before the comparison, `table-diff` checks the table against what each tree
recorded at `mtree build`. A tree whose primary key or replica identity
changed is not valid, and `table-diff` stops; a change of the other columns
makes it compute all leaf hashes of that node again. See
[Changes of the table](mtree-update.md#changes-of-the-table).

**Usage**

```
./ace mtree table-diff [flags] [cluster] <schema.table>
```

**Arguments**

- `[cluster]` — Optional; overrides `default_cluster`.

**Flags**

| Flag | Alias | Description | Default |
|------|-------|-------------|---------|
| `--dbname` | `-d` | Database name |  |
| `--nodes` | `-n` | Nodes to include (comma or `all`) | `all` |
| `--max-cpu-ratio` | `-m` | Share of this host's CPUs to use as parallel workers per node | `0.5` |
| `--max-connections` | `-M` | Maximum database connections per node (`0` = use `mtree.max_connections`, else derive from `--max-cpu-ratio`) | `0` |
| `--output` | `-o` | The report to write next to the result directory: `none`, `json` or `html` | `none` |
| `--max-html-rows` |  | Max rows per node pair in the HTML report (`0` = use `mtree.diff.max_html_rows`, or `10000`) | `0` |
| `--max-html-value-length` |  | Max characters of a value in the HTML report (`0` = use `mtree.diff.max_html_value_length`, or `1024`) | `0` |
| `--skip-cdc` | `-U` | Skip CDC processing (only rehash and compare) | `false` |
| `--cdc-timeout` |  | Seconds to drain CDC before giving up (`0` = use `cdc_processing_timeout` / default) | `0` |
| `--quiet` | `-q` | Suppress output | `false` |
| `--debug` | `-v` | Debug logging | `false` |

**Example**

```sh
./ace mtree table-diff --dbname=mydatabase my-cluster public.my_table
```

**Notes**

- When the diff finds differences, it writes a result directory; `--output json` or `--output html` adds a report with a matching name. A report can be built later from the result directory with [diff-report](../diff/diff-report.md).
- The HTML report shows at most `max_html_rows` rows for each node pair
  (`mtree.diff.max_html_rows`, default `10000`). The result contains
  every row that the diff collected; when `max_diff_rows` stops the diff
  early, its summary has `diff_row_limit_reached`, and more differences may
  exist. When the HTML report is truncated, it says so, and a
  repair plan built in it has rules only for the rows shown and
  `default_action: skip`, so `table-repair` does not change the other rows.
  With three or more nodes this holds per key, not per node pair: see the
  known limit in the `table-diff` docs.
- The number of differing rows of all node pairs together is bounded by
  `mtree.diff.max_diff_rows` (the shipped `ace.yaml` sets `1000000`; if the key
  is absent or `0`, the diff is unbounded). The bound is approximate: the
  ranges in work when it is reached are compared to the end. The pairs are
  compared in the order of their names, so the first pairs can take the whole
  bound. When the bound is reached, the ranges left are skipped, the report's
  `diff_row_limit_reached` flag is set, a warning is logged, and no stale
  block is refreshed. Re-run after repairing to surface the remaining
  differences. The differing rows go to disk as soon as they are found, so
  the bound does not protect the memory of the client; it limits the size of
  the result and the run time.
- If the comparison of a range fails, the diff fails and writes no result.
- The primary key columns must have the same types and the same collations on every node. The command stops with an error that names the column, the types or the collations, and the nodes when the name of a key type or the collation of a key column differs. The collations are compared by the settings that decide the order: the provider and the determinism; for libc the locale of `LC_COLLATE`; for ICU the ICU locale and the ICU rules; for the builtin provider its locale. For the default collation these are the settings of the database. Spellings of one libc locale are the same locale: `en_US.UTF-8` and `en_US.utf8`, or `POSIX` and `C`. The `LC_COLLATE` of a database with the ICU or the builtin provider is not compared, because it does not change the order of the key. A collation other than the default one must also have the same schema-qualified name on every node: two collations with the same definition under other names stop the task too. The version of the collation library is not compared: another ICU or glibc version on a node can order some key values in another way. The ranges of the diff are built in the order of one node, so they can then miss rows of the other node, and the check does not see it. Keep the collation libraries of the nodes on the same version. The checks compare only the name of each key type, not its definition. Keep the definitions of the key types the same on every node: the label order of an `enum`, the base type of a domain, the fields of a composite type. The checks do not compare them, and with another definition on a node the ranges of the diff, built in the order of one node, can miss rows of the other node. Other columns may have other types and collations on the nodes.
- The diff builds the ranges to compare on the server, with the type and the collation of each key column, so the ranges follow the order of the primary key index for every key type whose cast from `text` gives the same value as its input function. Key columns of type `oid` or of a reg* type are not covered: ACE does not match catalog objects between nodes (see [the note on catalog objects](../../index.md)). If a key type has a user-defined cast from `text` (`CREATE CAST`) that gives another value, the bounds of the ranges can change, and the diff can miss differences; use `table-diff` for such tables. The rows of two nodes are paired by the text of the key: `1.0` and `1.00` of a `numeric` key are two keys, each on one node only. See [Primary Key Types and the Postgres Type Boundary](../../design/merkle.md#primary-key-types-and-the-postgres-type-boundary).
- The tree stores the bounds of its leaves with the type and the collation of each primary key column. The command stops with an error when the bound columns of the tree differ from the key columns on a node, for example on a tree built by an earlier ACE for a key column with a collation other than the default one, a domain key, a `char(n)` or a `bit(n)` key. Run `mtree teardown-table` and `mtree build` for such a table. A change of the key itself makes the tree not valid before this check (see [mtree update](mtree-update.md#changes-of-the-table)).
- When *all* mismatched blocks between a node pair turn out to hold no row
  differences, the tree hashes were stale rather than the data divergent. The
  diff reports this, refreshes those blocks from live data (recorded in the
  summary's `stale_blocks_refreshed`), and the next diff runs clean. A pair
  with any real differences, a diff that reached `max_diff_rows`, or an
  `--until` filter is not refreshed. If the trees still disagree after a refresh, the nodes'
  leaf ranges have diverged; run `ace mtree build` to realign them.
