# Exit Codes and the Run Summary

The diff commands give their result in two forms that a program can read: the exit code and a run summary file. The commands are `table-diff`, `blockmap table-diff`, `table-rerun`, `mtree table-diff`, `schema-diff` (in every mode), `repset-diff` and `spock-diff`.

The log text and the text and HTML reports are for people. Their words and format can change in any release, so a script must not parse them. The exit codes and the fields of the run summary on this page are stable.

## Exit codes

| Code | Meaning |
|---|---|
| `0` | The run is complete. No differences. |
| `1` | Error. The run did not complete, and there is no verdict. |
| `2` | The run is complete. Differences were found. |
| `3` | The run ended, but some objects could not be compared, or were compared without data that the command needs. The verdict covers only the other objects. |
| `4` | Another ACE process works with the table, so the command did nothing. A later run can succeed. |
| `16`–`64` | Only `schema-diff --compare=structure`: the rank of the worst finding. Every one of these codes means that differences were found. See [schema-diff](schema-diff.md). |

Rules:

- When some objects could not be compared and other objects differ, the code is `3`: the result is not complete, and this is the more important fact. The summary still counts the objects that differ.
- An object that the command finds itself and that exists on some nodes only is a difference. The table or the schema that you name must exist on every selected node; otherwise the code is `1`.
- An object that the command was asked to compare, but could not read or compare, makes the result incomplete. A table that the user cannot read is such an object.
- A run whose only results are objects that it could not read or compare has no verdict, so its code is `1`; a run that has nothing to compare and no such objects is complete and found no differences, so its code is `0`.
- A table that you exclude with `--skip-tables` or `--skip-file` is not an object of the run. It is not compared or counted, and it is not a difference or a failure, also when it exists on some nodes only.
- A script that treats any code other than `0` as a failure still sees every error.
- ACE does not use the codes `126`, `127` and `128` and above. The shell uses them when a program cannot run, is not found or is stopped by a signal.
- A crash that ACE cannot catch ends the program with code `2` and without a new run summary. So take the code `2` as "differences found" only together with the run summary of the run.

A run with `--schedule` does not end after one comparison, so it has no exit code of a run and writes no run summary.

## The run summary

When a run ends, the command writes its summary as a JSON file in the working directory, next to the result of the run. The command writes it also when the run fails, and when an option has a value that is not allowed. Only a command line that ACE cannot read, for example one without the name of the table or with text where a number must be, gives no summary. The name of the file is a base name and `.summary.json`:

| Command | Base name |
|---|---|
| `table-diff`, `blockmap table-diff`, `table-rerun`, `mtree table-diff` | `<schema>_<table>_diffs-<timestamp>`: the name of the result directory, when the run writes one. A `table-diff` of a partitioned table or of a table with child tables uses the name of this table; `results` has the result directories |
| `schema-diff` | `schema-diff_<schema>-<timestamp>` |
| `repset-diff` | `repset-diff_<repset>-<timestamp>` |
| `spock-diff` | the name of its report, `spock_diffs-<timestamp>`, when it writes one, and `spock-diff-<timestamp>` otherwise |

When another result or summary already has the name, for example of a run of the same command in the same second, the base name gets a number at the end (`_2`, `_3`, and so on), in the same way as a result directory. A summary never replaces another summary. If the command cannot write the summary, it logs a warning, and the exit code does not change.

Example:

```json
{
  "command": "schema-diff",
  "target": "public",
  "status": "partial",
  "exit_code": 3,
  "counts": {"compared": 2, "identical": 1, "different": 1, "failed": 1, "missing": 0},
  "rows_different": 42,
  "results": ["public_orders_diffs-20261221120000"],
  "failures": [
    {"object": "public.events", "message": "no primary key found for table public.events"}
  ]
}
```

| Field | Meaning |
|---|---|
| `command` | The command, for example `table-diff` or `mtree table-diff`. |
| `target` | What the command compared: the table, the schema, the replication set, or the cluster for `spock-diff`. |
| `status` | `identical` (exit code `0`), `differences` (`2`, or a rank code of `--compare=structure`), `partial` (`3`) or `error` (`1` or another error code). |
| `exit_code` | The exit code of the run. |
| `counts` | The objects of the run, see below. |
| `rows_different` | The number of differing rows. Only the commands that compare rows have this field. When a run stops at `max_diff_rows`, more rows can differ. |
| `results` | The results that the run wrote: result directories, or the report file of `spock-diff`. |
| `failures` | What kept the run from a complete verdict: each object that could not be compared, or the error that stopped the run. `sqlstate` is the SQLSTATE of the PostgreSQL error, when there is one, so a script can act on the class of the error without reading the message. |

The counts are the same for every command:

- `compared`: the objects that the command compared. Each of them is `identical` or `different`.
- `failed`: the objects that could not be compared.
- `missing`: the objects that do not exist on every node.

What an object is depends on the command:

- `table-rerun` and `mtree table-diff`: the table.
- `table-diff`, `blockmap table-diff`, `schema-diff` and `repset-diff`: each table that stores rows. For a [partitioned table](table-diff.md#partitioned-tables-and-inheritance) this is each partition.
- `schema-diff --ddl-only`: each table, view, function and index. An object that every node has is identical, and any other object is missing.
- `schema-diff --compare=structure`: each table, and each object outside a table that has a finding, such as a type.
- `spock-diff`: each pair of nodes.

The HTTP API does not use the exit codes and does not write the run summary.
