# diff-report

Builds the HTML or the JSON report of a finished diff from its result directory. The command does not connect to a database, so you can run it on any host that has the result directory, and run it again with other limits.

A diff writes only its result directory by default. `--output html` and `--output json` of `table-diff`, `table-rerun` and `mtree table-diff` build the same report at the end of the diff, so you need the command for a diff that ran without `--output`, for the other report, or to build a report again. It also reads the per-table results of `repset-diff` and `schema-diff`.

**Usage**
```
./ace diff-report --diff-file <path> [flags]
```

**Flags**

| Flag | Alias | Description | Default |
|------|-------|-------------|---------|
| `--diff-file` | `-f` | The result directory (`<schema>_<table>_diffs-<timestamp>/`), or the JSON report next to it; for a JSON report the command reads the directory with the same base name (**required**) |  |
| `--format <html\|json>` |  | The report to build. | `html` |
| `--max-html-rows <int>` |  | How many rows, at most, the report shows for each node pair. `0` means `table_diff.max_html_rows` from `ace.yaml`, or `10000`. | `0` |
| `--max-html-value-length <int>` |  | The number of characters of a value that the report shows. A longer value is cut at the right side, with a mark that gives its full length. Key values are never cut. `0` means `table_diff.max_html_value_length` from `ace.yaml`, or `1024`. | `0` |
| `--quiet` | `-q` | Log only warnings and errors | `false` |
| `--debug` | `-v` | Debug logging | `false` |

**Output**

The report is written next to the result directory, with the same base name and the `.html` or `.json` extension. A report that is there already is replaced. The `--max-html-*` limits apply only to the HTML report; the JSON report has every row of the result.

**What the HTML report shows**

- For each node pair, the rows of the blocks in block order, and inside a block sorted by the text of the primary key. This order is only for display: it can differ from the order of the database (for example, `10` comes before `9`), but the same diff always gives the same order. Rows of all kinds are shown together: value differences and rows missing on one node.
- At most `--max-html-rows` rows for each pair. The last block that the report reads can be cut: it shows the first rows of that block file, which are not in key order. A row with no visible difference (see below) does not count toward the limit.
- When a value of a row is cut, the editor of a custom repair action for that row starts empty, so that a repair does not write a cut value.
- The number of rows that the report does not show, by kind.
- A row that exists on both nodes but shows no difference in the text of its values (for example a difference only in the spock metadata) is not shown; the report gives the number of such rows of the blocks it read.

The command needs the result directory. A JSON report without its result directory, for example one written by an older ACE, cannot be read.

**Example**
```sh
./ace diff-report --diff-file=public_customers_diffs-20260106120353 --max-html-rows=50000
```

**The result directory**

A diff that finds differences writes a directory `<schema>_<table>_diffs-<timestamp>/`:

- `manifest.json`: the table, the key, the columns and their types, the nodes, the format version, the version of the row hash, the counts of each node pair and the diff summary. The manifest is written last, and then the directory gets its final name. So a directory with this name and a manifest is a complete result, and the directory alone is enough for `table-repair`, `table-rerun` and `diff-report`. While the diff runs, the directory has a name with `.tmp-` in it; a run that stopped before the rename leaves such a directory, and ACE does not read it.
- One directory for each node pair, with one file for each compared block that has differences, for example `n1_n2/00003-000000017.jsonl`: the part of the table and the number of the block in that part. The names sort in block order.
- Each line of a block file is one differing row: its kind (`node1_only`, `node2_only` or `changed`), the row of each node and the row hash of each node. Each value of a column of the table is the text that the server prints for it, as a JSON string, or `null` for a NULL. The JSON report holds the same strings. `table-repair` and `table-rerun` read the block files; a report is only a view of the result.

A diff that fails, times out or is stopped writes no result. A report is written after the result is complete, as a separate step: when it fails, the diff writes a warning, and the result stays. The directory, its files and the reports are readable only by their owner, because they hold table data.
