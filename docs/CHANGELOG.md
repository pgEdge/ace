# Changelog

All notable changes to ACE will be captured in this document. This project follows semantic versioning; the latest changes appear first.

## [Unreleased]

### ⚠️ Breaking Change
- **Diff commands exit with a code that gives the result, and write a run
  summary.** `table-diff`, `blockmap table-diff`, `table-rerun`,
  `mtree table-diff`, `schema-diff`, `repset-diff` and `spock-diff` exit
  with `0` when the run is complete and found no differences, `2` when it
  is complete and found differences, `3` when some objects could not be
  compared, and `1` on an error, as before. Before, a run that found
  differences exited with `0`, and a `schema-diff` or `repset-diff` with a
  table that could not be compared exited with `1`. A script that reads
  `0` as "no differences" now gets the right answer; a script that reads
  any code other than `0` as an error must accept `2` and `3`. A table that
  the user cannot read now makes the result of `schema-diff` and
  `repset-diff` incomplete (`3`). A run whose only results are objects
  that it could not read or compare has no verdict and exits with `1`, as
  before. `repset-diff` now reports a table of the
  set that some nodes do not have as missing and does not compare it, as
  `schema-diff` does; before, it also counted the table as failed.
  `schema-diff --compare=structure` keeps
  its rank codes, and code `4` (the table is busy) does not change. Each
  run, except a run with `--schedule`, writes a summary in JSON next to its
  result, `<base name>.summary.json`, with the same fields for every
  command. See "Exit Codes and the Run Summary" in the diff commands.
- **A table is only the rows that it stores itself, and a partitioned table
  is compared partition by partition.** The diff commands compare each table
  with the table of the same name on the other nodes, without the rows of its
  partitions or child tables. `table-diff` of a partitioned table, or of a
  table with child tables through `INHERITS`, compares each table of the tree
  that stores rows; `schema-diff` in data mode and `repset-diff` do the same
  for the tables that they find. What changes for such tables:
    - Each partition or child that differs has its own result directory, and
      `table-repair` and `table-rerun` work with the name of the partition or
      the child. `table-repair` and `table-rerun` refuse a partitioned table.
    - The place of a row counts. A row that is in different partitions on two
      nodes is now a difference; before, only the values of the row counted.
    - A partition that some nodes do not have is reported as missing (exit
      code `2`). This includes a table that is partitioned on some nodes only.
    - The user of ACE needs the `SELECT` privilege on each partition and
      child. A privilege on the partitioned table only is not enough.
    - `--run-timeout`, `--max-diff-rows` and `--max-connections` count for
      each partition or child on its own.
    - `repset-diff` of a set with a partitioned table compares its partitions
      also when they are not in the set themselves.
    - The name of a partitioned table in `--skip-tables` or `--skip-file`
      excludes its partitions too, in `repset-diff` and in the data mode of
      `schema-diff`.
    - A `table-diff` that finds two rows with one primary key on a node stops
      with an error: the primary-key index of the table is damaged.
- **A diff writes only its result directory by default.** `table-diff`,
  `table-rerun`, `mtree table-diff`, `repset-diff` and
  `schema-diff --compare=data` have the new default `--output none`: the
  run writes only the result directory
  `<schema>_<table>_diffs-<timestamp>/`, which `table-repair`,
  `table-rerun` and `diff-report` read. `--output json` writes the JSON
  report next to it, as before, and `--output html` writes the HTML report
  and no JSON report. A script that reads the `.json` file after a run
  without `--output` must add `--output json`, or build the report later
  with `ace diff-report --format json`. A report is written after the
  result is complete, as a separate step: when it fails, the run writes a
  warning, and the result stays. The path of a result in the task store,
  in `diff_file` of the HTTP API and in the log is now the result
  directory. In the HTTP API, `table-diff` and `table-rerun` take `output`
  too, and an empty `output` means `none`; before, `table-diff` always
  wrote the JSON report. `schema-diff --compare=structure` writes no
  result directory: with `--output none` it prints the text report, with
  `--output json` it prints the findings as JSON, and it refuses
  `--output html`. `spock-diff` does not change.
- **The schema of ACE belongs to ACE.** `mtree init` creates the schema
  `mtree.schema`, marks it with a comment and gives no privileges on it to
  other roles. It refuses a schema that exists without this comment, for
  example `public`, a schema of the user or the schema of an earlier ACE
  release (see the `mtree init` page); `mtree build` and `mtree update`
  refuse it too.
  `mtree teardown` drops the schema with `CASCADE`, so do not keep other
  objects in it and do not create objects that depend on its objects.
  Connect ACE with a role of its own that applications do not use. A
  configuration reload no longer changes `mtree.schema`,
  `mtree.cdc.publication_name` or `mtree.cdc.slot_name`: such a reload is
  refused as a whole, and a new name needs a restart. `mtree init` no longer looks
  for the `#` operator that some earlier releases left in `public`: it is
  built on `bytea_xor` of the old schema and goes with that schema.
- **Values are compared by their `value::text`.** Two values are
  identical when `value::text` is identical. For most types this is the
  output of the type, as before; for a type with its own cast to `text`
  it is that cast. So `'a'` and `'a  '` of a `bpchar` column or key are
  now identical. Keys are matched by the same text. A diff result of an
  earlier ACE is refused by `table-repair` and `table-rerun`: run the diff
  again.
- **Columns are matched by name.** `table-diff`, `mtree` and
  `table-repair` compare a table when the nodes have the same columns in
  another order, for example after `pg_dump` of a table that inherits
  columns; before, such a table was refused with "schema differs between
  nodes". The columns are used in the order of their names everywhere,
  so the report lists them in this order and not in the order of the
  table. The key columns keep the order of the primary key.
- **Generated columns are not compared.** They are left out of the hash,
  of the report and of the writes of `table-repair`; the target node
  computes them.
- **Hash version 6.** Each column is hashed by the bytes of its
  `value::text` with `hashtextextended`, the row hash has 64 bits, and the
  block hash is the sha256 of the row count and the exact sum of the row
  hashes. `mtree update` and `mtree table-diff` refuse a tree with an
  older hash version and ask to build it again (see Upgrading); before,
  `mtree update` computed every leaf of such a tree again and kept its
  leaf bounds. The tree and the diff result record the basis encoding of
  the hashes. `SQL_ASCII` nodes are not counted when ACE selects it: the
  basis is the encoding of the other nodes if they all have the same one,
  UTF8 if they have different ones, and `SQL_ASCII` if every node has it.
  Only the nodes of the command count, so with mixed encodings an mtree
  command on another set of nodes can change the basis and make
  `mtree update` compute every leaf again.
  A node whose encoding is not the basis converts its values to UTF8
  before it hashes them, which is slower, and ACE writes a warning for
  it. A `SQL_ASCII` node never
  converts: it hashes its stored bytes as they are, without a warning, so
  its text hashes equal to the same text of the other nodes only if its
  bytes are already in their encoding. All nodes of a run must have the
  same byte order: the hash functions of the server give different
  values on a big-endian and on a little-endian server.
- **ACE needs PostgreSQL 15 or later on every node.** The documentation
  now gives this minimum. On PostgreSQL 14, the database has no locale
  provider, so the new check of the key collation sees a different
  collation on a PostgreSQL 14 node and on a node of a later version, even
  when both use the same locale. Earlier versions fail with SQL errors,
  for example in `table-diff` on the first block that differs. ACE does
  not check the server version when it connects.
- **`--max-connections` (`-M`) of `table-diff`, `repset-diff` and
  `schema-diff` has a new meaning.** It was an upper bound for the
  connection pool of each node, and `0` meant "compute from the number of
  CPUs of the client". Now it is the number of connections that
  `table-diff` opens to each node at the start of a task and keeps until
  the end, and a strict limit for the whole task, the comparison of the
  blocks that differ included. `0` means "take the value from the
  configuration file". Without any setting, cutting and hashing use 8
  connections per node, so they no longer depend on the client CPUs, and
  the comparison can open more, up to the number that
  `--concurrency-factor` gives. The `max_connections` field of the HTTP
  API and of scheduled jobs has the same meaning. `mtree` commands keep
  the old meaning of the flag and of `mtree.max_connections`.
- **`table-repair` applies each difference as a separate, checked row
  operation.** A row of the source of truth that the target does not
  have is an `INSERT`, a row that both nodes have is an `UPDATE`, and a
  row of the target only is a `DELETE`. Before, both inserts and updates
  were `INSERT ... ON CONFLICT DO UPDATE`, and `--insert-only` and
  `--bidirectional` used `ON CONFLICT DO NOTHING`. Each row operation
  must change exactly one row. Repair sends the row operations in
  commands of up to 1000 rows of one kind; each command runs in its own
  transaction, and a command with a failed row is rolled back. Repair
  then goes on with the next command, and at the end it reports the
  failed rows and fails the task. An error that does not come from a
  row (a connection, the client role, spock repair mode, the replication
  origin, a broken connection) stops repair at once with this error. If
  the answer to `COMMIT` is lost, the rows of that command go to
  `in_doubt_rows` of the report. Before, one error rolled
  back all changes on the node. On each node the deletes run first, then
  the updates, then the inserts. A row that appeared on the target after
  the diff is no longer overwritten, and a row that was deleted after the
  diff is no longer inserted again: both are now failed rows. The repair
  report lists `inserted_rows`, `updated_rows`, `deleted_rows` and
  `failed_rows` for each node instead of `upserted_rows`, and the dry
  run lists `would_insert` and `would_update` instead of
  `would_upsert`. In the log of skipped stale rows of a repair plan, the
  operation is `insert` or `update` instead of `upsert`. `--fix-nulls`
  works in the same way: one `UPDATE` for each row, which sets only the
  columns that are still NULL, so a value that appeared after the diff
  is not overwritten. The log of a failed command names the keys of its
  rows, not the SQL text and the values of the batch. With a repair plan
  on more than two nodes, a key that two node pairs give different row
  operations on one node is not changed there; it is reported as a
  failed row with the operation `conflict`.

- **`table-repair --bidirectional` repairs and reports each node once.**
  Repair took the node pairs one by one. With more than two nodes, a node
  that did not have a row got it from every other node that had it, and
  the second insert failed with its whole command. Now the inserts of all
  pairs are collected first. The same row from two pairs is inserted once,
  and a key with different rows is not inserted: it is reported as a
  failed row with the operation `conflict`. The repair report lists the
  changes by node, as the other modes do, and not by node pair:
  `inserted_rows` of each node, and `would_insert` in a dry run instead of
  `would_insert_into_<node>`. `--bidirectional` does not need a source of
  truth any more when `--insert-only` is not set: it never used one.

- **`table-repair --fix-nulls` does not choose between two values.** With
  more than two nodes, two nodes can have different values where a third
  one has a NULL. Repair took the value of the first node pair without a
  message. Now the row is not changed, and it is reported as a failed row
  with the operation `conflict`. The dry run and the repair report have the
  form of the other modes: the dry run prints the number of rows for each
  node, without the names of the columns, and the report lists
  `would_update` instead of `would_update_rows`. A row in `would_update` and
  `updated_rows` has its key and the columns to set side by side, without
  the field `updates`.

- **Every value of a diff is the text that the server prints for it.**
  `table-diff` and `mtree table-diff` read the rows that differ in the
  text format of the protocol, and keep each value as the output of its
  type. Every value of the table in the JSON report and in the block
  files is a JSON string, or `null` for a NULL; a NULL and an empty
  string stay different. Scripts that read numbers or booleans from the
  report must parse the strings. The report format version is 4.
  `table-repair` sends each value as this text and the server reads it
  with the type of the column, without the type modifier, so a value is
  never converted to a Go type and back: `numeric` `NaN` and
  `Infinity`, `-0`, timestamps and dates with `infinity`, `bytea`,
  arrays, ranges and the types of extensions reach the target as the
  source printed them. A key finds a row only when the row prints its
  key as this text. `--fix-nulls` fills a NULL with the text of the
  other node.
- **A repair plan gives keys as the server prints them.** The keys of
  `pk_in.equals` and `row_overrides` and the values of `custom_row` are
  the text of the YAML scalars: `1.50`, `007` and `true` are not
  converted. A key matches a row when the texts are equal, byte for
  byte. A `pk_in` range, the comparisons of `when` and `pick_freshest`
  are computed on a node with the type of the column, so `<` on a
  timestamp or a `numeric` column compares timestamps or numbers. A
  `when` comparison of two literals is refused. The HTML report writes
  the key text into the plans that it builds.
- **A `custom` action of a repair plan cannot change the primary key.**
  If `custom_row` sets a key column, the text of its value must be equal
  to the key text of the diff row; a template such as `{{n1.id}}` gives
  this text. Otherwise the plan is refused before any write. Before, the
  row was written with the key of `custom_row`: repair could write over
  another row with that key or add a new row, and the row of the diff
  stayed as it was.
- **`table-rerun` reads and writes a diff result directory.** It reads
  the keys from the result directory of the diff, reads the rows of
  these keys again by key text, compares them by row hash, and writes a
  new result directory, named as a `table-diff` result. `--output`
  asks for a report next to it. Before, it wrote a JSON file named
  `<schema>_<table>_rerun-diffs-<timestamp>.json`. The rows are read with
  the filter of the diff from its manifest (`--table-filter`,
  `--against-origin`, `--until`); before, the rerun read them without it,
  so a row outside the filter on one node turned into a changed row.
  `mtree table-diff` now writes its `--until` filter into the summary.
- **`table-repair` reads the diff result directory.** `--diff-file`, and
  `diff_file` of the HTTP API, take the result directory or the JSON
  report next to it, as `diff-report` does. Repair reads the entries from
  the block files of the directory. An entry says whether a row is on
  both nodes or on one node only, so repair no longer matches the rows of
  the two nodes by key. A change made by hand in the JSON report has no
  effect, and a JSON report without its directory cannot be repaired: run
  the diff again. A result with more than one entry for a key of a node
  pair is refused: repair cannot tell such rows apart.
- **A `numeric` value with other trailing zeros is a difference.** The
  row hash no longer wraps a `numeric` column in `trim_scale()`, so `1.5`
  and `1.50` give different hashes: the server prints them in a different
  way. A diff report keeps a value with its scale, as the server prints
  it, and repair writes it so. A `numeric` primary key stored as `1.50` on
  one node and as `1.5` on the other is two rows, each on one node only.
  A repair from a source of truth deletes the key of the target and then
  inserts the key of the source, as for a `float` key `-0` and `0`. This
  changes the leaf hashes of Merkle trees: build every tree again (see
  Upgrading).
- **`max_diff_rows` is one approximate limit for all node pairs of a run.**
  `table-diff` and `mtree table-diff` applied it to each node pair; now the
  differing rows of all pairs count against one limit. A block is compared
  completely or not at all, so the result can have more rows than the
  limit: at most the rows of the blocks that were in work when the limit
  was reached. `repset-diff` and `schema-diff` still apply it to each table.
  The same holds for `max_diff_rows` in the HTTP API and in scheduled jobs.
- **The `incomplete_pairs` field of the diff summary is removed.** When the
  comparison of a range fails, `mtree table-diff` now fails without a
  report, as `table-diff` does. Old reports with this field still load.
- **A repair plan refuses `bidirectional` on `row_mismatch`.** In a plan,
  `bidirectional` now only copies a row that one node has to the other
  node, as `--bidirectional` does. Before, on a row that both nodes had,
  each node got the row of the other node, so the two rows changed places
  and still differed. A rule with `diff_type: [row_mismatch]` and
  `bidirectional` is refused when the plan is read. A mismatched row that
  comes to `bidirectional` through another rule or a default action stops
  the repair with an error.

- **`mtree listen` holds the tables that CDC tracks.** While it runs,
  `mtree build` and `mtree teardown-table` of such a table stop with exit
  code `4` (see "One command at a time on a table" in Added). Stop
  `mtree listen` before you run them. `mtree update` and
  `mtree table-diff` still run next to `mtree listen` and work on the
  trees that it keeps, without their own CDC drain on the nodes where it
  runs.
- **`mtree init` refuses a node where it already ran.** Before, it
  dropped and created again the publication and the replication slot of
  such a node and wrote an empty list of tracked tables, so every tree
  of the node silently stopped getting changes. Now it checks every node
  of the command first and stops with an error before it changes any
  node. If another `mtree init` makes the schema of a node after that
  check, this init stops on that node, and the nodes before it keep what
  it created. Run `mtree teardown` first to start change tracking again
  from nothing. Check scripts that run `mtree init` more than once.
- **An incomplete `mtree table-diff` exits with code `3`.** When the diff
  skips the CDC drain of a node, because `mtree listen` holds the table,
  another consumer holds the slot or another mtree command holds a
  tracked table, it compares the tree as it is, and its result can miss
  recent changes. Before, it exited with `0`. Now it exits with `3`
  (incomplete), and its task context in the HTTP API has
  `"incomplete": true`. Check scripts that read the exit code.
- **`mtree build` has no option `--recreate-objects` (`-R`).** The option
  had no effect: `mtree build` always replaces the tree of the table. A
  command that still has it stops with an error, so remove it from your
  scripts. The HTTP API no longer has the field `recreate_objects` and
  refuses a request with it.
- **Scheduled jobs and the HTTP API refuse unknown options and values of
  a wrong type.** Before, they ignored a key that they did not know, for
  example one with a typing error, and the scheduler also ignored a
  value of a wrong type, so the run used the default and nothing
  reported it. Now a request gets `400` with the name of the field. If
  `args` of an enabled job has such a key or value, `ace start` with the
  scheduler (the default) exits with an error, and its API server stops
  too; on a reload it keeps the configuration that is in use. A number
  or a boolean in quotes, for example `block_size: "5000"`, was accepted
  in a job and is now an error. A number or a boolean without quotes in
  a text option of a job, for example `dbname: 2026`, was accepted too
  and now needs quotes. A negative `block_size`, `concurrency_factor` or
  `max_diff_rows` is an error too; before, it meant the default. A
  negative `table_diff.concurrency_factor` in `ace.yaml` is an error for
  jobs and requests in the same way. The scheduler now checks the values
  of the options too, for example `slicer`, at the start and on a
  reload; before, each run of the job failed. `schema-diff` and
  `repset-diff` check the options for their tables before they connect,
  so a wrong value, or a schema name that `table-diff` does not accept,
  stops the command at once and not at each table. See also Upgrading.
- **One rule selects the nodes of every command.** `--nodes`, and `nodes` in
  the HTTP API and in scheduled jobs, now mean the same for a cluster in
  `pg_service.conf` and in a JSON file. What changes:
    - A name that is not in the cluster, or a node that is not active, is an
      error that names every such node. With a JSON file,
      `schema-diff --ddl-only` and `schema-diff --compare=structure` left
      such a name out without a message and compared the other nodes, and
      the data mode of `schema-diff` and `repset-diff` failed at each table.
    - A list without a name, such as `--nodes ""`, is an error. Before, it
      meant every node with `pg_service.conf` and no node with a JSON file.
    - `table-diff`, `repset-diff` and `spock-diff` stop with an error when
      `all` gives fewer than two nodes, as `schema-diff` does, and
      `mtree table-diff` when one node is selected in any way. Before,
      `table-diff` and `mtree table-diff` compared nothing and reported no
      differences.

### Upgrading
- **Build every Merkle tree again.** ACE does not upgrade Merkle trees
  of an earlier major version or their metadata table (see
  `docs/design/index.md`): `mtree update`, `mtree table-diff` and
  `mtree build` stop with an error and change nothing. The new
  `mtree init` refuses the schema that an earlier release created and
  changes nothing on that node, but the nodes before it in the cluster
  may already be initialized. Clean up on every node first, as the
  `mtree init` page describes: drop the replication slot and the
  publication of the earlier release (a slot that stays keeps WAL on the
  node; the old `mtree teardown` drops only `ace_mtree_slot` and
  `ace_mtree_pub`), remove its other objects or drop its schema if only
  ACE used it, and if the schema stays, set `mtree.schema` to a new
  name. Then run `mtree init` once and `mtree build` for each table.
- **Check `table_diff.max_connections` in `ace.yaml`.** It is now the old
  name of `max_connections.default`, so its value has a new meaning. It
  was an upper bound: the pool opened a connection only when a worker
  needed one, and with a small `concurrency_factor` it opened fewer. Now
  `table-diff` opens that many connections to every node at the start of
  each task and keeps them to the end. With
  `table_diff.max_connections: 16`, every task holds 16 connections to
  every node, and an API server or the scheduler that runs two tasks at
  the same time holds 32. Set it to the number of connections that one
  task may use, or to `0` to let cutting and hashing use 8. The same
  applies to `--max-connections` in scripts, and to `max_connections` in
  HTTP requests and in scheduled jobs.
- **Run the diff again before a repair or a rerun.** `table-repair` and
  `table-rerun` do not read a diff report of an earlier ACE. A table with
  a `numeric` column can show new differences: values that differ only in
  their trailing zeros.
- **Check `postgres.max_parallel_workers_per_gather` in `ace.yaml`.** A
  settings file made by `ace config init` of an earlier version has
  `max_parallel_workers_per_gather: 0`, and ACE keeps sending this value.
  Remove the line to let the server and the planner decide on parallel
  workers.
- **Check the scheduled jobs in `ace.yaml` and the clients of the HTTP
  API.** Options that an earlier version ignored or accepted can now be
  errors (see Breaking Change). One such option in an enabled job is
  enough to stop `ace start` with the scheduler, together with its API
  server. The error names the job and the reason.
- `compare_unit_size` (`--compare-unit-size` / `-u`, the HTTP API field,
  the scheduler job argument and `table_diff.compare_unit_size` in the
  settings file) is no longer used. ACE still accepts it, ignores it and
  writes a warning. Remove it from your commands, jobs and settings file.

### Added
- **Scheduled jobs and the HTTP API have all options of the diff
  commands.** New for jobs: `block_timeout`, `run_timeout`, and for
  `table-diff` also `max_html_value_length`, `against_origin` and `until`.
  New for the HTTP API: `block_timeout`, `run_timeout`; for `table-diff`
  also `max_html_rows`, `max_html_value_length`, `against_origin` and
  `until`; `table_filter` for `schema-diff` and `repset-diff`; and
  `compare` for `schema-diff`.
- **`recovery_mode` in the HTTP API.** A `table-repair` request can repair
  the result of a diff with `against_origin`, as `--recovery-mode` does on
  the command line.
- **`run_timeout` for `table-rerun` in the HTTP API**, as `--run-timeout` on
  the command line.
- `table-diff` has the flag `--max-diff-rows`, and `schema-diff` and
  `repset-diff` have `--table-filter` (`-F`). Before, these options were
  only in jobs and, for the first one, in the HTTP API and `ace.yaml`.
- **One `table-repair` of a table at a time.** Before it changes anything,
  `table-repair` takes the table on every node of the repair, in the same
  way as the mtree commands: it shows a claim in the `application_name` of
  a connection that it keeps for its whole run, `r` on a source of truth
  that it only reads and `w` on the other nodes. A second repair of the
  same table stops at once if the two repairs use a node where at least
  one of them has a `w` claim; it changes nothing and exits with the code
  4, and its error names the repair in the way. Repairs that only read
  the same source of truth do not stop each other. The HTTP API answers `409 Conflict`
  with `"error": "table_busy"`. `--dry-run` takes nothing. A repair now
  keeps one session on each node from the start to the end, and stops
  before it changes anything if a node of the diff is not reachable;
  before, it skipped such a node with a warning and connected to it later.
- **One command at a time on a table.** An mtree command takes its table
  on every node of the command before it does any work: `mtree build`,
  `mtree update`, `mtree table-diff` and `mtree teardown-table` take the
  table of the command, and `mtree listen` takes every table that CDC
  tracks. A second mtree command on a table that another one holds, from
  any host, does nothing and stops at once. The exceptions are
  `mtree update` and `mtree table-diff` of a table that `mtree listen`
  holds: they work on the tree that `mtree listen` keeps ("One command at
  a time on a table" in the mtree documentation says when the result of
  the diff is incomplete). The error names the node, the table and the
  holder (command, backend PID, and client address and start time when
  the role of ACE may see them) and says how to stop a holder that hangs.
  The exit code is `4`, the HTTP API answers `409 Conflict` with
  `"error": "table_busy"` before it starts a task, and Go callers can
  check `ErrTableBusy` with `errors.Is`. A command shows the table that
  it takes in the `application_name` of a connection that it keeps for
  its whole run, `ace mtree <command> <claim> <tag>`, and looks in
  `pg_stat_activity` for another command that claims the same table.
  The claim ends with the session, so a command of a process that died
  holds nothing. The CDC
  drain of `mtree update` and `mtree table-diff` takes all tracked tables
  of a node for its time and is skipped on a node where another command
  holds a table. `mtree teardown` stops while any other mtree command
  works on a node, also a first build of a table that has no tree yet,
  and every other mtree command stops while teardown runs.
  `mtree update` now opens its pools once for the whole run.
  `mtree teardown --force` (`force` in the HTTP API) removes the trees
  without this check. A pooler in transaction mode is not supported for
  mtree commands.
- **Diff result directory.** `table-diff` and `mtree table-diff` (and the
  per-table runs of `repset-diff` and `schema-diff`) write the differing
  rows to disk while they compare the blocks, into a directory
  `<schema>_<table>_diffs-<timestamp>/`: a manifest and one file for each
  compared block that has differences. A report is built from it at the
  end of the run when `--output` asks for one. So the memory of the
  client no longer grows with the number of differences, and a diff with
  millions of differing rows no longer runs out of memory while it writes
  the report. A run that fails, times out or is stopped writes no result.
  The task context of the task store and of the HTTP API has the path of
  the directory as `diff_result_dir`.
- **`ace diff-report`** builds the HTML report (`--format html`, the
  default) or the JSON report (`--format json`) from a result directory,
  without a database connection, and can run again with other limits. A
  report that is there already is replaced. `--output html` and
  `--output json` of the diff commands build the same report at the end
  of the diff.
- **`--max-html-value-length`** (`table_diff.max_html_value_length` and
  `mtree.diff.max_html_value_length` in `ace.yaml`, default 1024) cuts each
  value that the HTML report shows to this number of characters, with a
  mark that gives the full length. Key values are never cut.
- The JSON report has the row hash of each row of each node in the new
  optional field `row_hashes`.
- **Time limits for `table-diff`, `repset-diff` and `schema-diff`.**
  `--block-timeout` (`table_diff.block_timeout` in `ace.yaml`, default 60 s)
  limits one query on one block: the hash of a block, or a key query or a
  row read of a block that differs. `--run-timeout` (`table_diff.run_timeout`,
  default 0, no limit) limits the diff of one table; for `repset-diff` and
  `schema-diff` it applies to each table on its own, and `table-rerun` has
  it too. When a limit is reached, ACE cancels its queries on all nodes
  and the diff fails with an error that names the limit. Each such query
  holds a snapshot only while it runs, so the block limit also bounds how
  long it holds back vacuum on a node. The block limit
  does not apply to the cut of the table into blocks: a cutting worker
  holds one snapshot for all its parts, and only `run_timeout` limits it,
  which by default means no limit. The block limit was a fixed 60 s for the
  hash queries only. In the comparison of the blocks that differ, the time
  spent waiting for a free connection counted toward it; now the wait does
  not count. **The queries that look
  for the differing rows of a block had no limit before and now have the
  60 s default.**
  If a diff of very wide rows fails with a block timeout after the
  upgrade, raise `table_diff.block_timeout` or set it to `0`.
- Diff reports have a `format_version` field. `table-repair` and
  `table-rerun` refuse a report of another version: a report of a newer
  ACE, and a report of an earlier ACE, which has no such field. Run the
  diff again to get a report that they can read.
- **A number of connections for each node.** The new `max_connections`
  section of `ace.yaml` sets a default and optional values for single
  nodes, named `<cluster>.<node>`:

  ```yaml
  max_connections:
    default: 4
    nodes:
      demo.n1: 8
  ```

  `--max-connections` sets one value for all nodes and has priority over
  the file. `table_diff.max_connections` is the old name of
  `max_connections.default`. The limit is per task: an API server or the
  scheduler that runs two tasks at the same time can use twice as many
  connections to a node. A value that the user sets is a strict limit for
  the whole task, the comparison of mismatched blocks included. Without
  any value, cutting and hashing use 8 connections, and the comparison can
  open more, up to the number that `--concurrency-factor` gives.
- `table_diff.key_map_max_memory_mb` (default 512): the memory limit for
  the keys of one mismatched block while table-diff, repset-diff and
  schema-diff look for the differing rows. A block that needs more stops
  the run with an error that names the table, the block, the nodes and the
  setting. `0` means no limit.
- `mtree.diff.key_map_max_memory_mb` (default 512): the same limit for
  `mtree table-diff`.

### Changed
- **`--quiet` works in the same way in every command.** The log has only
  warnings and errors, and there are no progress bars. The path of a result
  with differences is still in the log. What a command prints as its result,
  such as the text of a `table-repair --dry-run`, does not change. Before,
  only the `blockmap` commands and `diff-report` did this; most other commands
  accepted the flag and ignored it. With `--debug`, `--quiet` has no effect.
- `mtree build`, `mtree update` and `mtree table-diff` write the messages about
  their progress to the log, as the other commands do. Before, they printed
  them to the standard output.
- An error about the arguments of `blockmap table-diff` and
  `mtree table-diff` shows the full name of the command.
- **The report of `table-repair` lists the deletes that it skipped.** With
  `--insert-only` or `--upsert-only`, the rows that exist only on a target
  stay there. The report of a repair now lists them for each node as
  `skipped_deletes`. Before, only the report of a dry run had this list.
- **Foreign partitions no longer stop the comparison of a table.**
  `table-diff` compares the partitions and child tables that store rows and
  writes the names of the foreign ones to the log. Before, it refused the
  whole table.
- **`schema-diff` and `repset-diff` use the block lists of blockmap**, as
  `table-diff` does, for each table that has one. The HTTP API and scheduled
  runs still read the whole tables.
- **`table-diff`, `schema-diff`, `repset-diff` and `blockmap` accept schema and
  table names that need quotes in SQL**, such as `events-2026`. Before, they
  refused a name with other characters than ASCII letters, digits and `_`. A
  name with a dot is still refused.
- The task context of `schema-diff` and `repset-diff` in the HTTP API has
  `diff_result_dirs`, the result directories of the tables that differ, and
  `tables_missing`.
- **The diff commands work with `track_commit_timestamp` off.** Before,
  `table-diff`, `mtree table-diff` and `table-rerun` failed at the first
  row that differs when the setting was off on a node. Now they read the
  setting on every node at the start. If it is off on at least one node,
  they write a warning that names the nodes and do not read the commit
  timestamps and origins of the rows on any node: `commit_ts` and
  `node_origin` are null in the result, and its summary has the new field
  `commit_ts_tracked` with the value `false`. An option that selects rows
  by commit timestamp or origin (`--until`, `--against-origin`) is refused
  before the comparison then.
  `table-repair` refuses, before the first write, a repair that needs the
  timestamps or origins when the diff result does not have them:
  `--preserve-origin`, and a repair plan that reads `commit_ts` or
  `node_origin` or has `allow_stale_repairs: false`. A plan with
  `allow_stale_repairs: false` is also refused when the setting is off on
  a node of the repair at that time.
- **`auto_repair_config` is no longer in the sample configuration.** The
  section had no effect: ACE does not repair tables by itself. A
  configuration file that still has it stays valid.
- **`debug_mode`, `diff_batch_size`, `max_diff_batch_size` and
  `mtree.diff.block_size` are no longer in the sample configuration.** They
  had no effect. Use the option `--debug` of a command to get debug messages,
  and `--block-size` of `mtree build` to set the size of a leaf block. A
  configuration file that still has them stays valid.
- **One default block size, 10000 rows.** `table-diff`, `schema-diff` and
  `repset-diff` use it from the command line (before, `100000`), and from
  the HTTP API and the jobs of `ace start` when `table_diff.diff_block_size`
  is not set (before, `100000` in the HTTP API, and a job without
  `block_size` failed). `blockmap build` and `mtree build` already had this
  default. `diff_block_size` is a legacy name for `block_size`: a
  configuration file that sets it keeps its value, but the sample
  configuration, which the Docker image also uses, no longer sets it to
  `1000`. If `min_diff_block_size` is larger than `10000`, give
  `--block-size` on the command line, or the diff is refused.
- **`table-diff` and `schema-diff` take more than three nodes in
  `--nodes`.** A list with more than three names was refused, while `all`
  on a cluster with more than three nodes compared every pair of them. A
  list of names now works in the same way.
- **ACE connections no longer set `max_parallel_workers_per_gather = 0`
  by default.** The server setting and the planner decide on parallel
  workers, so a hash query can use the cores that the workers of ACE
  leave idle. These workers come from `max_parallel_workers` of the
  server. `postgres.max_parallel_workers_per_gather` in `ace.yaml` still
  sends a value of `0` or more; with no value or a negative one ACE sends
  nothing.
- **ACE connections set `enable_seqscan = off`.** On a table with no
  planner statistics, the first and the last block of `table-diff` and of
  `mtree build` have one bound, and the planner could read each of them
  with a sequential scan of the whole table. ACE now sends
  `enable_seqscan = off` on every connection, unless the new option
  `postgres.keep_server_seqscan` in `ace.yaml` is `true`. Every query of ACE on
  a user table selects rows by the primary key, and the setting
  discourages the planner from using a sequential scan when an index scan
  of the key is available; it does not forbid one.
- **CDC finds the leaf of a changed key with one index probe.** The tree
  table of a Merkle tree has a new index on `(range_start, node_position)`
  of its leaves, which `mtree build` creates. Before, each transaction that
  CDC applied read all leaves of the tree, so on a large tree with many
  small transactions `mtree update` and `mtree listen` could fall behind
  the slot. Build the trees of an earlier ACE again to get the index. A
  tree whose bound is too large for an index entry has no index; when
  `mtree update` splits a leaf at such a bound, the tree loses the index.
- **`mtree listen` applies the transactions with one applier, in the order
  of the stream.** Before, it applied them in parallel workers. Now it
  applies a large transaction in batches of `cdc_flush_batch_size`
  changes, as `mtree update` does.
- **CDC applies many small transactions in one tree transaction.**
  `mtree listen`, `mtree update` and `mtree table-diff` collect complete
  transactions into a batch and apply the batch in one tree transaction,
  which goes to the node in one round trip. Before, each transaction was
  one tree transaction with several round trips and its own commit, so
  `mtree listen` could not follow a moderate write load. A batch is
  applied when it and the next transaction together reach
  `cdc_flush_batch_size` changes, or when its first transaction came
  `cdc_apply_batch_ms` ago (new option, default 100 ms), so with a low
  load a change reaches the tree up to this time later. A repeated update
  of one key in a batch marks its leaf once. A tree transaction that ends
  with a deadlock or a serialization failure is tried again.
- `mtree build` checks that the leaves of the new tree follow each other:
  each leaf must start where the leaf before it ends and not after its own
  end, and the last leaf, and only the last leaf, must have no end. The
  bounds are compared as values of the key type, in the collation of the
  key. A `--ranges-file` with gaps, overlaps, decreasing bounds or a last
  leaf with an end now stops the build with an error, before the table
  joins the CDC publication.
- **mtree commands stop when a primary key column has another collation
  on a node, and table-diff warns.** The collation decides the order of the
  key, and the blocks are key ranges. mtree builds its leaves and the
  ranges of the diff in the order of one node, so on a node with another
  order a range can hold other rows, and the diff could miss rows. The
  collations are compared by the settings that decide the order: the
  provider, the determinism, the `LC_COLLATE` locale for libc, the locale
  and the rules for ICU, the locale for the builtin provider, and for the
  default collation these of the database. Spellings of one libc locale,
  such as `en_US.UTF-8` and `en_US.utf8`, are the same locale; the library
  version is not compared. A collation other
  than the default one must also have the same schema-qualified name on
  every node. A key type is compared by its name only, not by its
  definition: the label order of an enum, the base type of a domain and
  the fields of a composite type must be the same on every node, and this
  is not checked. table-diff covers
  every key on every node, but a key can fall into two blocks on a node,
  so it can report rows that are the same on both nodes; it now logs a
  warning that names the column, the collations and the nodes.
- **mtree commands stop when a primary key column has another type on a
  node**, for example `varchar(3)` on one node and `text` on another. The
  diff looks up a row by its key cast to the key type, and such a cast can
  cut the key, so the row was lost from the diff without an error. Other
  columns may still have other types; the diff reads the rows of each node
  with the column types of that node.
- **The HTML report shows the rows in a new order.** It shows the blocks of
  the table in key order and the rows of a block sorted by the text of the
  key, with value differences and missing rows together. It showed all value
  differences first, then the missing rows, and compared numbers in a key as
  numbers; now 10 comes before 9. The last block shown can be cut; its rows
  are then the first rows of its block file, not in key order.
- **The JSON report is compact**, with every row on a line of its own,
  instead of indented. Its content and `format_version` do not change. The
  rows of a node pair are no longer sorted by key: they come in block order,
  and inside a block in no fixed order.
- Every ACE connection sets `client_connection_check_interval = 5000` (ms),
  so a backend in a long query stops it within a few seconds when ACE stops
  without closing its connections, for example when the kernel kills it.
  Before, the backend ran the query to the end and held its snapshot, and
  so held back vacuum on that node.
  Set `postgres.client_connection_check_interval` in `ace.yaml` to change
  it, or to `-1` to leave the server's setting in place. A server on
  Windows does not support the setting; ACE keeps the connection to such a
  server without it.
- **`table-diff` opens its connections at the start and keeps them.** It
  opens the connections for cutting and hashing to every node before any
  other work, and the pool no longer closes them because of their age or
  idle time, so another client cannot take their slots in the middle of a
  run. If a server refuses a connection because it has no free slot
  (SQLSTATE 53300), `table-diff` goes on with the connections that it
  has, writes a warning that names the node, and the comparison phase
  then runs no more tasks at the same time than the smallest node has
  connections. A node that accepts no connection stops the run.
- **A cutting worker keeps one transaction for all its parts.** It cuts on
  its own connection, in one read-only `REPEATABLE READ` transaction, and
  never waits for the hash workers. While the cut runs, the anchor node
  cannot vacuum rows that became dead after it started; the cut reads the
  key index once, so this lasts one pass over the index. This applies to
  `mtree build` too.
- table-diff finds the differing rows of a mismatched block in one pass
  over the block on each node, instead of splitting the block in two again
  and again and reading all rows of the last ranges. Each node sends only
  the key and an 8-byte row hash of every row; the keys of the node with
  fewer rows go into a map, and the other node is checked against it.
  Only the differing rows are then read in full, by primary key, one index
  lookup per key. The key values are compared as text, so no key type
  needs special code on the client.
- `mtree table-diff` uses the same row search. It no longer reads the
  keys and row hashes of both nodes into memory, and it no longer stops
  with an error when a mismatched block has a `numeric` or `time` primary
  key.

### Fixed
- **`schema-diff`, `repset-diff` and `table-diff` of a partitioned table read
  the cluster configuration again for each table.** If the configuration
  changed during a run, the tables of one report were compared on different
  nodes. Also, `schema-diff` and `repset-diff` failed at each table when the
  nodes in `pg_service.conf` have databases with different names. Now a run
  selects its nodes once, at the start.
- **A node in `pg_service.conf` could get the user, the password or the TLS
  settings of another node.** When the sections of a node did not have one of
  these values, ACE took it from another node of the cluster. So a node whose
  password is in the password file (`~/.pgpass`) got a wrong password when
  another node had one in `pg_service.conf`, and the command failed. Now a
  node takes its values only from the section of the cluster and from its own
  section. A value that is in neither gets the usual default of PostgreSQL
  clients, for example `PGUSER` or the password file. If only one node of a
  cluster had such a value and all nodes need it, move it to the section of
  the cluster. ACE also failed with `role "" does not exist` when no section
  had a user; now it checks the privileges of the user of the connection.
- **`mtree` commands accepted a `max_connections` that is too large.** They
  checked only the minimum of 2. `mtree table-diff` and `mtree update` then
  converted the value to a 32-bit number for the size of the pool, so a very
  large value became a different one, which could be zero, negative or 1.
  Now the `mtree` commands refuse a value above 262143, as the diff commands
  do. This applies to `--max-connections`, the HTTP API and
  `mtree.max_connections` in `ace.yaml`.
- **`table-repair --recovery-mode` could fail late.** Without a source of truth
  and with the result of an ordinary diff, the repair passed the check of its
  options and failed later, before it changed a row. Now the check asks for the
  source of truth: only the result of a diff with `--against-origin` lets ACE
  choose it.
- **The repair report did not have all options.** `supplied_args` in the
  report of `table-repair` now has `fix_nulls` and `preserve_origin` too,
  and the record of the task has the same options as the report. Before, the
  record also lost its options when the repair ended.
- **`repset-diff` did not use the list of nodes in its checks.** With
  `--nodes n1,n2` and a JSON cluster configuration, each run failed with
  `no nodes found in cluster config`. With a pg_service file, the run
  looked for the tables on every node of the cluster, so it failed if a
  node that was not selected was not available. Now it reads only the
  selected nodes, and refuses a list with one node before it connects, as
  `table-diff` and `schema-diff` do. At least one selected node must have
  the replication set.
- **`table-repair --preserve-origin` could write a row with the origin of
  another row.** Repair looked for the replication origin and the commit
  timestamp by the key of a row after it had chosen the row to write. With a
  repair plan it could take them from the old row of the target, and with
  a source of truth and more than two nodes from a later version of the
  source row. Spock resolves conflicts by the commit timestamp, so such a
  row could later win or lose a conflict that it should not. Now the origin
  comes from the row that gives the values. A row that a `custom` action of
  a repair plan builds has no origin and is written as a new local change.
- **`table-repair` wrote NULL into columns named `commit_ts` or
  `node_origin`.** The diff commands kept the commit timestamp and the
  origin of a row under these names next to the columns of the table, so
  a column with the same name was lost from the result, and its value took
  the place of the metadata. A repair then wrote NULL into the column and
  reported success, `--preserve-origin` used the value as the origin of the
  row, and `allow_stale_repairs: false` used it as the commit timestamp.
  Now the metadata is apart from the columns, and `table-repair` refuses,
  before the first write, a diff result with a row that has no value for a
  column of the table. Run the diff again if an earlier build wrote the
  result.
- **`mtree table-diff` next to `mtree listen` could lose a change or stop
  on a deadlock.** The diff writes the tree before the comparison and
  refreshes stale leaves after it, while `mtree listen` marks leaves
  dirty. A mark that `mtree listen` committed while the diff hashed the
  leaf was cleared, so the leaf kept a stale hash and later diffs missed
  the change; and the two could stop with `deadlock detected`. Now a
  command that writes the hashes of a tree locks the tree for the time of
  its transaction. `mtree listen` does not wait for this lock: it keeps
  the changes of that tree in a file in the new directory
  `mtree.cdc.spool_dir`, applies the changes of the other tables as
  usual, confirms their position to the server, and applies the kept
  changes when the command ends. The file is synced before the position
  is confirmed, and a mark of the tree in the ACE schema on the node
  shows that the file exists. A command that finds the mark but not the
  file marks all leaves of the tree dirty. `spool_dir` must be an
  absolute path. A CDC drain of `mtree update` or `mtree table-diff`
  applies such files first. The
  new option `mtree.cdc.spool_max_mb` limits their size: when they
  reach it, `mtree listen` waits for the command. A configuration reload
  that changes `spool_dir` is refused as a whole.
- **`schema-diff --ddl-only` reported success with one selected node.**
  With `--nodes all` on a cluster with one active node, the command
  printed `Not enough nodes to compare` and exited with success. Now
  `schema-diff` fails with an error in every mode when fewer than two
  nodes are selected, before it connects to any node. `--compare=structure`
  now reads the same nodes as the other modes.
- **`mtree build --analyse` did not run `ANALYZE`.** The option of the
  CLI and the `analyse` field of the HTTP API had no effect, so the build
  took the row estimates from the statistics the table already had.
  Now the build runs `ANALYZE` on the table on every node before it
  reads the row estimates. Before it changes any node, the build checks
  on every node that the role of ACE may analyze the table, because the
  server skips such a table with only a warning. If the check or
  `ANALYZE` fails on a node, the build stops with an error that names
  the node.
- **mtree compared keys with the leaf bounds in the collation of the
  database.** The leaves are cut in the order of the key column, but the
  bound columns of the tree had the default collation. For a key column
  with another collation, CDC could count a change for a wrong leaf, so
  the leaf of the key kept an old hash and `mtree table-diff` missed the
  change; the leaves could get positions out of key order after a split;
  and `mtree update --rebalance` failed on a composite key with "could
  not determine which collation to use for string comparison". Now the
  bound columns, and the attributes of the key type of a composite key,
  have the type and the collation of the key column.
- **`mtree build` failed on a `char(n)` or `bit(n)` key longer than one
  character.** The bound columns were `character(1)` and `bit(1)`. Now
  they are `bpchar` and `"bit"` without a length.
- **`mtree teardown` left the Merkle trees, their metadata and the schema
  on the nodes.** It dropped only the publication, the replication slot
  and the CDC metadata, although the documentation said that it removes
  everything that `mtree init` created. Now it drops the publication and
  the replication slot named in `ace.yaml` and recorded in the schema of
  ACE, then the schema with `CASCADE`, on every node of the command. It
  refuses a schema that `mtree init` did not create and changes nothing
  on that node.
- **`schema-diff --compare=structure` reported a difference in the
  options of every column on current PostgreSQL releases.** The server
  stores a version of each column in `attoptions` under the key
  `pg_attver`. Its value comes from the WAL position of the node, so two
  nodes with the same schema almost always have different values. Now
  the structure comparison leaves this key out. Other column options,
  such as `n_distinct`, are still compared.
- **`schema-diff --compare=structure` reported the same composite type as
  different when one node had dropped an attribute.** `DROP ATTRIBUTE`
  leaves a gap in the attribute numbers, and a dump and restore of the
  type, as in the structure sync of Spock, has no gap. The comparison used
  these numbers, so it reported each attribute after the gap as absent on
  one node and present on the other. Now the attributes are matched by
  name, and their order is compared on its own: the same attributes in
  another order are one finding, `attribute order`. A finding on an
  attribute is now named `attribute (name)`, without a number.
- **`schema-diff --compare=structure` reported an array column as
  incompatible when the array type had another name on a node.** The
  server names an array type by itself and adds underscores when the name
  is taken, and `pg_dump` does not dump array types, so the same array
  type can have another name on each node. The report showed the same
  type, for example `mood[]`, on both sides. Now an array type is named by
  its element type, for a column, a composite attribute, the base type of
  a domain and the subtype of a range.
- **`schema-diff --compare=structure` reported the default of a `serial`
  column when its sequence had another name on a node.** `serial` adds a
  number to the name of the sequence when the name is taken, and a renamed
  table keeps the old name of its sequence. Now a sequence that the column
  owns is shown as `<owned sequence>` in the default. A default that uses a
  sequence the column does not own still shows and compares its name.
- **The CDC of `mtree` counted a change for a wrong leaf, or stopped with
  an error, for some keys.** ACE built the key of a changed row in the
  client: a composite key as a record literal without quotes, and a simple
  key cast to the bare name of its type. A key text with a comma, a double
  quote, a parenthesis or a backslash gave an error or another key, an
  empty text gave NULL, a primary key in another order than the columns of
  the table gave another key, and a key type out of the `search_path` or
  with a name that needs quotes gave an error. With another key
  the leaf of the row stayed clean, and a later `mtree table-diff` could
  miss the change. Now ACE sends the text of each key column as it is, in
  the order of the primary key, and the server builds the key with the
  cast type of each column. A NULL or an unchanged TOAST value in a key
  column stops CDC with an error. CDC also stops with an error when the
  replica identity of a table is not its primary key, for example
  `REPLICA IDENTITY FULL`: before, it took all columns as the key. It
  stops in the same way when the key columns of a change have other names
  than the primary key columns now, for example after a RENAME COLUMN of
  a key column. A change of the primary key columns needs a new
  `mtree build`. The changes of a table that was dropped or renamed while
  they waited in the replication slot are skipped with a warning.
- **`mtree listen` hung without a message after an error.** When a change
  stopped the listener of a node with an error, the listener waited until
  the user stopped ACE, and the error was not reported. The listeners of
  the other nodes went on, and `mtree listen` exited with code 0 even when
  all listeners had stopped with errors. Now the listener of the node stops
  at once, `mtree listen` stops the listeners of all nodes and exits with
  the error and a non-zero exit code.
- **A bounded CDC drain made no progress when one apply was slow.**
  `mtree update` and `mtree table-diff` did not answer the server while
  they applied a batch of changes. When the apply took longer than
  `wal_sender_timeout`, the server ended the replication connection, and
  the drain got the same transaction again from its start, without
  progress, until `cdc_processing_timeout`. Each round added the counters
  of the batches that were already applied again. Now ACE sends a status
  update to the server every `min(wal_sender_timeout / 2, 10 s)`, also
  while an apply waits. When `wal_sender_timeout` is 0 or ACE cannot read
  it, the interval is 10 s.
- **CDC confirmed positions that it had not applied.** `mtree listen`
  confirmed to the server, and wrote to its metadata, the position of the
  changes that it had received, not of the changes that it had applied.
  The bounded drain could confirm a position a little after the end of a
  transaction, where the next transaction can start. After a crash, the
  server could then skip changes that the tree did not get. Now the
  confirmed position is always the end of the last transaction that ACE
  has fully applied. The only other position is the target of a bounded
  drain: when the server shows that it has no more transactions up to the
  target, ACE confirms and stores the target after it has applied all
  transactions before it.
- **`mtree` used a tree after a change of the primary key of the table.**
  `mtree update` and `mtree table-diff` read the current primary key at
  each run, and CDC took the key of a change from the current replica
  identity; both used it with a tree that was cut in the order of the old
  key. With other key columns of the same type, or the same columns in
  another order, changes were counted for wrong leaves without an error,
  and a later diff could miss them. Now the tree records the key it was
  built for, and `mtree update` and `mtree table-diff` compare it with the
  table on each node first. A change of the key or of the replica identity
  marks the tree as not valid, and the commands stop with an error that
  says what changed and asks for `mtree build`.
- **`mtree` did not see a change of a non-key column.** A type change can
  rewrite the stored values (for example, round them) with no row change
  in the CDC stream; a new or dropped column changes the hashed row.
  The leaf hashes stayed as before, so two nodes could look equal while
  their rows differed. Now `mtree update` and `mtree table-diff` find such
  a change and compute all leaf hashes of that node again.
- **`mtree build` accepted any replica identity.** With `FULL`,
  `NOTHING`, or `USING INDEX` on other columns, CDC could not find the
  leaf of a change, and with `NOTHING` every `UPDATE` and `DELETE` on
  the table failed once the table was in the CDC publication. Now
  `mtree build` accepts only `REPLICA IDENTITY DEFAULT` on a primary key
  that is not `DEFERRABLE` (PostgreSQL does not use a deferrable key as
  the replica identity), or `USING INDEX` on an index with exactly the
  primary key columns, the same on every node, and checks it before the
  table goes into the publication.
- **`table-diff` and `mtree` converted the bounds of the blocks to Go
  values.** A key type that the driver did not know, or could not decode,
  stopped the run with an error, and a value that the Go type could not
  hold exactly moved the bound of a block to another key. Now the slicer,
  the block hash and the Merkle tree read each bound as the text that the
  server prints for it and send it back as text cast to the type of the
  key column. The ranges file of `mtree build --write-ranges` holds each
  bound as JSON strings. `--ranges-file` reads a file of an earlier
  version only for a key of number, boolean, text, date or timestamp
  types; for another key type, for example `bytea`, `uuid` or `interval`,
  write the file again.
- **`mtree table-diff` could miss differing rows for some primary key
  types.** ACE sorted the bounds of the mismatched blocks in the client,
  and this order was not the order of the server for a `text` key in a
  collation other than `C`, an `enum`, a `citext` or a `numeric` key,
  and for types that the driver did not know. A range of such bounds
  then selected no rows, and the diff reported fewer differences than
  there were. Now the server of the first node of a pair sorts the
  bounds and builds the ranges, with the type and the collation of each
  key column.
- **`coalesce_priority` of a repair plan took the value of the last node.**
  With `coalesce_priority: [n1, n2]`, a column that was not NULL on both
  nodes got the value of `n2`. Now the first node in the list that has a
  value gives it.
- **A key that two nodes print in a different way was reported as a
  changed row.** For example, `-0` and `0` in a `float8` key, or
  `'Alice'` and `'alice'` in a `citext` key: the server holds them as
  equal, so the read of the rows by key found the same row for both
  texts. Now a key text finds only the row that prints it, and the diff
  reports a row on each node only. With a source of truth,
  `table-repair` deletes the key of the target first and then inserts the
  key of the source, so one repair is enough. With `--insert-only`,
  `--upsert-only` or `--bidirectional` there is no delete: the insert of
  the source key fails with a unique violation and is reported as a
  failed row, and the rows stay as they were.
- **`table-repair` reported `COMPLETED` when some nodes failed.** The
  task status is now `FAILED`, and the command returns an error.
- **Ctrl-C or SIGTERM during `table-diff`, `table-rerun`, `repset-diff` or
  `schema-diff` killed ACE at once.** ACE did not close its connections and
  left the task in the `RUNNING` state. Now the first signal stops the
  queries on all nodes, closes the connections and records the task as
  `FAILED` with "interrupted by signal". A second signal stops ACE at once.
- **After an error on one node, `table-diff` kept the other queries
  running.** Now the first error stops the queries on all nodes, and the
  run reports that error instead of the "query cancelled" errors of the
  other workers.
- **`table-rerun` reported rows it could not find in the report as
  differences with no row to show.** It matched the rows it read to the
  report by a printed key, so a key that prints in another form, such as a
  numeric key `1.50` in a report from an earlier ACE, did not match, and a
  row deleted on both nodes was counted too. The rerun now matches rows to
  the report by key position, and a row deleted on both nodes is not a
  difference: the nodes agree on it.
- **`table-rerun` dropped rows with a uuid, numeric or time key.** It read
  the rows of the nodes in another form than the report, so the keys did
  not match. It then reported such a row as a difference with no row to
  show.
- **The stale check of a repair plan was skipped for numeric and uuid
  keys.** With `allow_stale_repairs: false`, repair overwrote such a row
  even when it had changed after the diff. The check now reads the keys in
  the form of the report.
- **`table-diff` and the mtree commands failed on a column of an enum whose
  name starts with `numeric` or `decimal`.** ACE took such a type for a
  numeric type and wrapped the column in `trim_scale()`, which does not
  exist for it. ACE no longer wraps any column in `trim_scale()`.
- **A slow node no longer makes `table-diff` slow on the other nodes.**
  The hash workers of all nodes took tasks from one queue, and a worker
  that waited for a busy node kept its slot, so the tasks of a node with
  free connections waited too. Now every node has its own hash workers,
  each on its own connection, and its own position in the list of blocks.
- **A hash query no longer fails with a timeout because it waited for a
  connection.** The 60 second limit of a hash query started before the
  worker got a connection from the pool. Every hash worker now holds its
  connection, so the limit counts only the query.
- **The cut of `table-diff` no longer lasts as long as the hashing.**
  Blocks went to the hash workers through a bounded buffer, so the cutting
  workers waited when the hash workers were behind, and they also took
  connections from the same pool as the hash workers. On the anchor node,
  a cutting worker that has finished now becomes one more hash worker on
  its connection.
- **`--debug` printed the password of the database user.** The debug
  message with the connection string had the password in it when the
  password came from the cluster definition. The message now has all other
  parameters and says only if a password is set.
- **The task record of `table-rerun` had the type `TABLE_DIFF`, and the
  record of `repset-diff` had no replication set.** Now the task store and
  `GET /api/v1/tasks/{id}` show `TABLE_RERUN`, as the API reference says,
  and the name of the set in `repset`.
- **`schema-diff` recorded its tables in the wrong task store.** The
  `table-diff` of each table wrote its record to the default database
  (`ACE_TASKS_DB` or `./ace_tasks.db`), also when the server or the job had
  another `taskstore_path`, and also with `skip_db_update`. Now it uses the
  settings of the `schema-diff`, as `repset-diff` does.
- **A task that stopped with a panic had the status `COMPLETED`.** Now the
  task record of `table-diff`, `table-rerun`, `table-repair`,
  `schema-diff`, `repset-diff` and `spock-diff` has the status `FAILED`
  then.
- **`schema-diff` and `repset-diff` found a wrong option only at the first
  table.** With a wrong block size, concurrency factor or time limit they
  connected to every node and then failed with the same error once for each
  table. Now they check these options first and stop with one error. This
  also applies to `--ddl-only` and `--compare=structure`.
- **`table-diff` refused every block size when `ace.yaml` had no
  `max_diff_block_size`.** Now such a file sets no upper limit.

## [v3.0.0]

> **⚠️ This release has breaking changes. Read Breaking Change and
> Upgrading below before you upgrade.** In short:
> - Upgrade every host that runs ACE at the same time, before any of them
>   runs `mtree update` or `mtree table-diff`. The first update moves each
>   Merkle tree to a new hash format, and ACE 2.1.x can write leaves into
>   the new format without an error, which can hide differences.
> - Going back to 2.1.x after that needs `mtree build` of each tree.
> - `mtree` now refuses partitioned tables and inheritance parents. Earlier
>   versions could build a tree on one only in rare cases, and the tree broke
>   at the first change to a partition or child, so few installs have one.
> - Connections fail if a connection pooler does not pass ACE's session
>   settings through to the server.
> - Windows and Debian bullseye are no longer supported.

### ⚠️ Breaking Change
- **Merkle trees move from hash version 2 to hash version 4, and an earlier
  ACE cannot use them after that.** The hash version is an internal number
  of the Merkle tree format, not an ACE release: it is stored with each
  tree, on each node, and names the algorithm of every leaf hash in it.
  ACE 2.1.x writes version 2. This release changes the leaf hash twice, and
  both changes ship together (version 3 was never released):
  - Version 3: every ACE connection fixes the session settings that change
    how a value is printed (`TimeZone`, `DateStyle`, `IntervalStyle`,
    `extra_float_digits`, `bytea_output`, `lc_monetary`). With version 2,
    equal rows with a `timestamptz`, `money`, `float` or `interval` column
    could hash differently on nodes with different settings, and the diff
    reported rows that were equal.
  - Version 4: each row is hashed on its own with `sha256()`, and a leaf
    combines the row hashes with a count and four sums instead of joining
    the text of all its rows. Version 2 joined the column values with `|`
    and printed NULL as an empty string, so a NULL and an empty string, or
    `('a|b', 'c')` and `('a', 'b|c')`, gave the same leaf hash and
    `mtree table-diff` reported the nodes as equal. Its single string per
    leaf also failed with "out of memory" past 1 GB. Version 4 also gives
    the first leaf no lower bound: with version 2, rows that were already
    on another node at build time, with a key below the smallest key of
    the reference node, were in no leaf and were never compared.

  A version 2 tree goes to version 4 on its first `mtree update`, or on
  the first `mtree table-diff`, which runs an update first. That update
  marks every leaf, hashes the whole table again on each node and writes
  version 4, in one transaction per node; no rebuild is needed, and the
  leaf bounds stay as they are.

  The upgrade is one way. The tree lives in the database, not on the host
  that runs ACE, so any host with ACE and access to the cluster can update
  it: a scheduler, an API server, a cron job. ACE 2.1.x upgrades a tree
  whose version is older than its own, but accepts a newer one as it is.
  If a 2.1.x host updates a version 4 tree, it recomputes the changed
  leaves with the version 2 algorithm and leaves the version at 4, without
  an error. Those leaves bring back the false matches above, and no later
  run recomputes them, because the version says they are current. This
  release refuses a tree with a version newer than its own and changes
  nothing on any node, so this cannot happen again in later upgrades. To
  go back to 2.1.x, rebuild each tree with `mtree build` of 2.1.x. See
  Upgrading below, and the block hash and first block entries under Fixed.
- **Windows is no longer supported.** ACE now supports Linux and macOS
  only, and the release has no Windows archives. ACE protects its reports
  with POSIX file modes (see Security below), and on Windows these do not
  stop other local users from reading the table rows in them, so the build
  now stops on Windows. On a Windows host, run ACE in WSL or in the
  container image, with its output directory on the Linux file system.
  Reports written by earlier Windows builds keep their Windows ACLs after a
  move to WSL: delete them, or restrict their ACLs by hand.
- **Debian bullseye packages are no longer built.** Packages are built for
  Debian bookworm and trixie, and Ubuntu jammy, noble and resolute.
- **Connections fail when a session setting does not reach the server.**
  ACE sends fixed values for `TimeZone`, `DateStyle`, `IntervalStyle`,
  `standard_conforming_strings`, `client_encoding` and other settings when
  it connects. If the server reports another value, for example because a
  connection pooler dropped the parameter, the connection fails with an
  error that names the setting. See the session defaults entry under Fixed.
- **`mtree` refuses partitioned tables and tables with inheritance
  children.** This takes away nothing that kept working. Earlier versions
  built a tree on such a table only in rare cases, and the tree did not
  stay current:
  - A partitioned table stores no rows itself, and autovacuum never
    analyzes it, so its row estimate was 0 and `mtree build` failed with
    "0 rows on all nodes; add data". It built only if someone had run
    `ANALYZE` on the parent by hand.
  - An inheritance parent usually built only if it held rows of its own,
    not just in its children.
  - Once built, the tree broke at the first change to a partition or a
    child: CDC reports the change under the name of the partition or
    child, which has no tree, so the CDC drain failed, and with it
    `mtree update` and `mtree table-diff` for every table on that node.

  Build a tree on each partition instead; CDC reports its changes under
  its own name, so it stays current. `table-diff` still compares the whole
  partitioned table. A tree left by an earlier version must be removed
  with `mtree teardown-table`; see Upgrading below.
- **A role with `SELECT` on only some columns of a table is refused.** It
  used to compare only the columns it could read. See the catalog entry
  under Changed.
- **Output and defaults that scripts may depend on:**
  - `mtree table-diff` exits with an error when part of the comparison
    failed. It used to report "TABLES MATCH" and exit 0.
  - The `total_rows_checked` summary field is the exact number of rows of
    the anchor node that match the filter, not the planner estimate for
    the whole table.
  - The HTML report shows at most `max_html_rows` rows per node pair,
    10,000 by default. The JSON report still has every row.
  - `--max-cpu-ratio` starts half as many workers on `mtree build` and
    `mtree update` as before, for the same value.
  - ACE connections set `max_parallel_workers_per_gather = 0`, so the
    server no longer adds parallel workers to ACE's queries.
  - `table-diff --ensure-pgcrypto` has no effect and prints a warning.

### Upgrading
1. Upgrade every host that runs ACE, including the scheduler and the API
   server, before any of them runs `mtree update` or `mtree table-diff`
   with the new version. An ACE 2.1.x left running can write old leaves
   into a tree that the new version has upgraded.
2. If ACE connects through a connection pooler, check that the pooler
   passes the session parameters through, for example with a `table-diff`
   on a small table. If it does not, connections fail and the error names
   the setting.
3. If you have a Merkle tree on a partitioned table or on a table with
   inheritance children, remove it with `mtree teardown-table` of the new
   version, which also takes the children out of the CDC publication; the
   `teardown-table` of 2.1.x left an inheritance parent in it. Most
   installs have none: earlier versions built such a tree only in rare
   cases (see Breaking Change), and if you have one, `mtree update` has
   most likely been failing on that node since the first change to a
   partition or child. Build trees on the partitions instead, or use
   `table-diff` for the whole table.
4. Plan the first `mtree update` or `mtree table-diff` of each tree. It
   hashes the whole table on each node in one transaction, which takes
   about as long as the hashing part of `mtree build`. Trees keep their
   leaf bounds; rebuild a tree with `mtree build` if you want leaves of at
   most `block_size` rows.
5. Run `table-diff` again before `table-repair` with a diff file made by
   an earlier version if the table has `money` columns.
6. Check scripts and jobs that read the exit code of `mtree table-diff`,
   the `total_rows_checked` field, or the HTML report, or that set
   `--max-cpu-ratio`.
7. Grant `SELECT` on the whole table, and `USAGE` on its schema, to roles
   that ACE runs as.
8. Remove the leftover `#` operator before the next Spock `add_node`, as
   described in the `bytea_xor` entry under Fixed.

To roll back to an earlier ACE, rebuild each Merkle tree with `mtree build`
of that version, and recreate the `#` operator as described in the
`bytea_xor` entry.

### Added
- **`table-diff` can take block bounds from a sample, and chooses the way
  to cut by itself.** `--slicer` (`table_diff.slicer` in `ace.yaml`,
  `slicer` in the HTTP API) is `cutter`, `sample` or `auto`, the default;
  `repset-diff` and `schema-diff` have it too. The cutter walks the
  primary-key index and is slow when many pages of the table are not
  all-visible, because then it reads the heap for every row. The sample
  reads 10 keys per block with `TABLESAMPLE SYSTEM` (1% of the pages for a
  block size of 1000), and its cost does not depend on the visibility map.
  `auto` takes the sample only for a key that does not follow the physical
  row order (`pg_stats.correlation` below 0.1 for every key column) on a
  table where more than 5% of the pages are not all-visible, and never
  with a row filter (`--table-filter`, `--against-origin`, `--until`) or
  on a partitioned table or a table with child tables. `auto` also takes
  the cutter if the sample query fails or gives too few keys, and if the
  sample shows that rows with near keys share heap pages (the catalog
  cannot see this when the correlation is low). The sample query is
  limited by the block timeout. The result of a diff does
  not depend on the way to cut. The log and the `slicer` field of the
  summary show the choice and why. If a run cut by a sample hits the block
  time limit, the error advises to run again with `--slicer=cutter`.
- `--max-connections` / `-M` on `mtree build`, `mtree update`, and
  `mtree table-diff`, with `mtree.max_connections` in `ace.yaml` and
  `max_connections` on the matching HTTP API endpoints. It caps the
  connection pool per node the same way the flag already does on the diff
  commands, for when ACE runs on a host with many more cores than the
  database servers. One connection holds the tree's transaction, so `N`
  connections means `N - 1` hash workers on `mtree update` and
  `mtree table-diff`. `mtree build` also runs cutting workers on the
  reference node out of the same pool, so they count against the cap and a
  build needs at least 3.
- The mtree commands log the worker count they settle on, along with the
  host CPU count and the flags it was derived from.
- **`schema-diff --compare=structure` checks table definitions directly,
  without reading any data.** This new mode checks column type, `NOT NULL`,
  identity, generated, storage options, default, and collation; the replica
  identity key and its operator classes; `PRIMARY KEY`, `UNIQUE`, `CHECK`,
  `FOREIGN KEY`, and `EXCLUDE` constraints; partition bounds; and the full
  definition of every domain, range, composite, and enum type used by a
  compared column, not just its name. Types are matched by name and
  definition, never by OID, because two nodes set up on their own can give
  the same user-defined type a different OID. Each difference found gets one
  of five ranks (`cosmetic`, `equivalent-differing`, `narrowed`,
  `incompatible`, `absent`), and the process exits with the code of the
  single worst rank found (`0`, `16`, `32`, `48`, or `64`). `--skip-tables`
  and `--skip-file` work the same way as they do for the default data diff.
  `--output=json` prints a structured report instead of text, but only when
  `--output` is given by hand on the command line, since `json` is also
  `--output`'s default value for every other mode. Not yet supported:
  `--schedule` and `--output=html`. Not checked by this mode:
  non-constraint indexes, triggers, rules, sequences, views, materialized
  views, storage parameters, column order, comments, and ACLs. See the
  `schema-diff` command docs for the full list of findings and exit codes.
- **`table-diff` says what differs when the table definitions do not
  match.** It used to say only that the table schemas do not match between
  nodes. It now runs the same comparison as `--compare=structure` on the
  two nodes and prints the differences, naming the nodes and columns. If
  that comparison finds nothing or cannot connect, it prints the column and
  key lists of both nodes.
- **Foreign tables, views, and partitioned tables with foreign partitions
  are refused with a clear message.** `table-diff`, `table-repair`, and
  `mtree` previously failed on these with "no primary key found", or in the
  case of an inheritance parent with a foreign child, hashed the foreign rows
  and then failed on a system column. ACE now reads the table's partitions and
  children in one catalog query and says what the relation is and why it
  cannot be compared. Other relations that are not tables, such as a
  sequence or an index, get a message that names what they are. A view
  with an underscore-prefixed table of the same name beside it gets a
  message mentioning that table, since it may be the table behind the view
  (the coldfront tiered layout). `schema-diff` and `repset-diff` list the
  foreign tables and views they skip. `repset-diff` also leaves out any
  other relation it cannot compare, such as a partitioned table with a
  foreign partition, instead of failing the run on it; when one node
  refuses a relation, it is left out on every node, with a warning that
  names the node and the reason. Comparing the heap parts of a partitioned
  table that has foreign partitions is future work.

### Changed
- **ACE reads table metadata from the system catalogs, so a read-only role
  can run it.** The `information_schema` views show only objects the user
  has privileges on, and `table_constraints` ignores `SELECT`, so a role
  that could only read a table saw no primary key: `table-diff` and `mtree`
  failed with "no primary key found". ACE now reads `pg_class`,
  `pg_attribute` and `pg_constraint`, which show every object. With this:
  - `table-diff`, `mtree` and `table-repair` check `USAGE` on the schema
    and say when it is missing, instead of failing with a raw "permission
    denied for schema" error.
  - A role with `SELECT` on only some columns of a table is refused with a
    message that says so. Before, the columns it could not read were left
    out of the comparison without a warning.
  - `schema-diff` and `repset-diff` list the tables the role cannot read as
    skipped, naming the node, the same way as foreign tables and views.
    `schema-diff` used to leave these tables out without a word. A run that
    compares nothing because the role can read none of its tables fails.
- **The columns of a composite primary key are read in the order of the
  constraint.** ACE read them from `information_schema.key_column_usage`
  without an `ORDER BY`, so their order was not guaranteed, although
  PostgreSQL returned them in the order of the constraint in practice. ACE
  builds its `ROW(...)` comparisons and `ORDER BY` from that list, and in
  another order those queries could not use the primary key index. No
  wrong or slow result from this has been seen; the order is now
  guaranteed, and the key is read from `pg_constraint`.
- **`table-diff` no longer refuses a table with a `bytea` value larger than
  1 MB.** Before each run it read the longest value of every `bytea`
  column on every node, which read the whole table, and refused to run if
  one was over 1,000,000 bytes. The check was not needed: rows reach ACE
  only for blocks whose hashes differ.
- **The reference config in the repository is now `ace.sample.yaml`.** The
  tracked `ace.yaml` made `ace config init --path ace.yaml` fail in a
  checkout with "config file already exists". `ace.sample.yaml` is the same
  file that `ace config init` writes, which now also includes
  `max_connections` and the `adaptive_drain_*` settings. The example had
  `concurrency_factor: 1`; the default is `0.5`. Running `./ace` from a
  fresh checkout now needs `ace config init` first. The container still
  reads `/etc/ace/ace.yaml`.

### Fixed
- **`mtree table-diff` failed on a table with a `uuid` primary key** as soon
  as the nodes had a different row, with `invalid input syntax for type
  uuid`. It sent the Go rendering of the key back to the server instead of
  the key itself.
- **`mtree table-diff` missed rows on tables with a `uuid` or `bytea`
  primary key.** It sorted the bounds of the blocks that differ in Go, in an
  order that did not match the server's, and a block whose bounds came out
  reversed selected no rows. In one test it reported 6 of 9 differing rows,
  with no error. These keys are now sorted the way the server sorts them,
  and so is `NaN` in a float key. A `text` key with a collation other than
  `C`, and `enum` or `citext` keys, can still sort differently, and keys
  such as `numeric` are not ordered correctly at all; use `table-diff` for
  those tables. The `mtree table-diff` docs list the key types.
- **`table-diff` and `mtree table-diff` could miss a row with a composite
  key that holds the delimiter `|`.** The keys `('a|b', 'c')` and
  `('a', 'b|c')` were joined into the same text, so the two rows were taken
  for one and a change between them was not reported. `mtree` also dropped
  one of two block bounds that printed the same way, such as
  `('a b', 'c')` and `('a', 'b c')`, which could leave rows out of the
  comparison.
- **`mtree table-diff` reported "TABLES MATCH" and exited 0 when part of
  the comparison failed.** A worker that failed to compare a range logged
  the error and dropped the range. Now the summary lists the node pairs
  that were not fully compared and the command fails. The summary file is
  still written.
- **`mtree update` failed on every run once it had to split the last block
  of a table whose key column has upper-case letters**, such as `"UserId"`.
  The split queries did not quote the column name.
- **`mtree` said "0 rows on all nodes; add data" for a partitioned table that
  has data.** A partitioned table has no storage, so its row estimate was
  empty, and a tree on it would not stay current anyway: CDC reports changes
  under the name of the partition. `mtree` now refuses a partitioned table
  with a message that names its partitions; build a tree on each partition,
  or use `table-diff` for the whole table. `mtree` also refuses a table with
  child tables through inheritance, for the same reason.
  An earlier version could build a tree on such a table if the table was
  analyzed. Then a change in a partition or a child makes the CDC drain fail,
  and `mtree update` and `mtree table-diff` fail for every table on that
  node. Remove such a tree with `mtree teardown-table`.
- **`mtree teardown-table` left an inheritance parent in the CDC
  publication.** It dropped the table from the publication without `ONLY`,
  so PostgreSQL also tried to drop the child tables and failed on a child
  that was not in the publication; ACE then logged that the publication was
  not found. Teardown now drops the table with `ONLY`, and also takes out a
  child that is in the publication but has no tree of its own, as an
  earlier ACE added the children of a parent along with it. A child with
  its own tree stays.
- **A change to a key on the bound between two Merkle tree leaves was
  counted in both leaves.** CDC counters and leaf row counts treated
  `range_end` as part of the leaf, while leaf hashes did not. A key equal
  to `range_end` went to two leaves: both were marked dirty, and the
  insert and delete counters that drive split and merge grew twice. Now
  `range_end` is exclusive everywhere, and such a key goes to the next
  leaf only. Diff results did not change.
- **`mtree build` made leaves much larger than `block_size`.** It took the
  leaf bounds from the same kind of sample as `table-diff`. It now cuts the
  leaves with the same code, so a new leaf holds at most `block_size` rows
  on the reference node, and it hashes the leaves on all nodes at the same
  time instead of one node after another. On a 100M-row table the build
  took about half the time.
- **`table-diff` made blocks much larger than `block_size`.** The block
  bounds came from a `TABLESAMPLE` of the key split with
  `ntile(rows / block_size)`. On large tables the sample had fewer rows than
  buckets, and `SYSTEM` sampling takes whole pages, so with a key in
  physical order a block could hold a million rows. Such a block could hit
  the 60-second hash timeout and stop the diff, and it made the workers
  uneven. Now ACE walks the primary-key index on the anchor node and starts
  a new block every `block_size` rows, so a block holds at most
  `block_size` rows there when it is cut. Several workers cut the table at
  the same time, each in its own key range, and hashing starts with the
  first block. The key ranges come from the histogram of the first key
  column, or from a small sample if there is no histogram. On a 100M-row
  table with a key in physical order `table-diff` ran 5 to 9 times faster.
  The log shows how ACE built the blocks. The summary field
  `total_rows_checked` is now the exact number of rows of the anchor node
  that match the filter, counted by the cut; before, it was the planner
  estimate of the whole table.
- **`table-diff` reported a match when the anchor node had no rows.** It
  built no blocks, so rows of the other nodes were never compared. Now the
  whole key space is one open block in this case.
- **Every ACE connection now sets `max_parallel_workers_per_gather = 0`**
  (`postgres.max_parallel_workers_per_gather` in `ace.yaml`; `-1` keeps the
  server setting). ACE runs its hash queries from many workers already, and
  without this Postgres could add parallel workers to each of them.
- **Equal rows could have different hashes on nodes with different session
  defaults.** table-diff and mtree hash the text that the server prints for
  a row, and the CDC walsender prints the values of each change as text.
  This text depends on `TimeZone`, `DateStyle`, `IntervalStyle`,
  `extra_float_digits`, `bytea_output` and `lc_monetary`. ACE used the
  defaults of each server, so, for example, a `timestamptz` column on two
  nodes with different `TimeZone` gave a false difference. ACE also read
  text in the encoding of each database, while it expects UTF-8.
  Every ACE connection, including the replication connection, now sends
  fixed values for these settings when it connects: `TimeZone = UTC`,
  `DateStyle = 'ISO, MDY'`, `IntervalStyle = postgres`,
  `extra_float_digits = 3`, `bytea_output = hex`, `lc_monetary = C`,
  `standard_conforming_strings = on` and `client_encoding = UTF8`. They
  have priority over `ALTER ROLE ... SET`, `ALTER DATABASE ... SET` and
  `PGOPTIONS`. If the server reports another value for `TimeZone`,
  `DateStyle`, `IntervalStyle`, `standard_conforming_strings` or
  `client_encoding` (for example, because a connection pooler dropped the
  parameter), the connection fails with an error that names the setting.
  This change raised the internal Merkle tree hash version to 3, which was
  never released; this release ships version 4 (see Breaking Change), and
  the next `mtree update` recomputes all stored hashes of a tree once.
  A diff file made by an earlier version of ACE can hold `money` values in
  the format of the server's `lc_monetary`. Run `table-diff` again before
  `table-repair` with such a file.
- **Block hashes failed with "out of memory" (SQLSTATE 54000) on large blocks,
  and some different rows gave the same hash.**
  The hash of an mtree leaf or a `table-diff` block joined the text of all its
  rows into one string. When a block held a few million rows, this string grew
  past the 1 GB limit that Postgres has for one value. The text also lost
  information: a NULL and an empty string gave the same text, and so did
  `('a|b', 'c')` and `('a', 'b|c')`, so the diff did not see these
  differences.
  Each row is now hashed separately: the `sha256()` of the `ROW(...)::text`
  form of the row, converted to UTF8. The block hash is built from the row
  count and from the sums of the four 64-bit words of the row hashes, so its
  memory does not grow with the number or the width of the rows. It does not
  depend on the order of the rows, and a row that appears twice counts twice:
  in an inheritance tree, the parent and a child can hold rows with the same
  key, and a XOR of the row hashes would cancel two equal rows. The row form
  keeps NULL, empty strings and delimiters apart. Numeric values still hash
  without trailing zeros. The hash does not depend on the database encoding
  or on the byte order of the server.
  The internal Merkle tree hash version is now 4: the next `mtree update`
  computes all stored leaf hashes again, in one transaction per node.
  `mtree update` and `mtree table-diff` now refuse a tree with a hash version
  newer than the ACE that runs them, and change nothing on any node. Such a
  tree was written by a newer ACE, and an older algorithm must not recompute
  its leaves. ACE versions released before this one do not have this check.
  To go back to one of them after `mtree update` has moved a tree to
  version 4, rebuild the tree with `mtree build` of that version first.
- **`table-diff` and `mtree` failed on tables with a `numeric[]` column.**
  ACE wrapped such a column in `trim_scale()`, which has no array variant.
- **`table-diff` and `mtree` no longer need pgcrypto.** The block hash uses the
  built-in `sha256()`. `table-diff --ensure-pgcrypto` has no effect now and
  only prints a warning.
- **Merkle tree diff did not compare rows with keys below the smallest key of
  the reference node.** The tree takes its block bounds from one node, and the
  first block started at the smallest key on that node. Rows on other nodes
  with a smaller key were in no block, so no block hash covered them and the
  diff reported the nodes as equal. Rows inserted after the build were
  compared correctly. The first block now has no lower bound, in the same way
  as the last block has no upper bound. Hash version 4 (see above) also
  covers this change, so a tree built by an earlier version computes all its
  block hashes again on the next `mtree update` or `mtree table-diff`.
- **`mtree table-diff` opened a separate connection pool for every compare
  worker and every node pair, so a per-node connection cap did not hold.**
  With `W` workers on a three-node cluster, one node could see `W + 2` pools,
  each as large as the cap. The diff now opens one pool per node and shares
  it across the tree traversal, the range comparison, and the stale-block
  refresh, so `--max-connections` is the most connections ACE holds on a
  node during a diff. Without a cap the pool is one connection per worker
  plus one.
- **`--max-cpu-ratio` on `mtree build` and `mtree update` started twice as
  many workers as the ratio implied.** The build and update paths multiplied
  the ratio by two, so `-m 0.1` on a 14-core host ran 3 hash queries per node
  at once instead of 1. The ratio now means the same thing on every mtree
  command: that share of the CPUs on the machine running ACE, and never fewer
  than one worker. The default of `0.5` therefore runs half as many workers
  for `mtree build` and `mtree update` as before.
- **ACE's hash queries could each fan out into Postgres parallel workers,
  multiplying the load on the database server.** ACE now sends
  `max_parallel_workers_per_gather = 0` as a session setting on every
  connection, so this covers `table-diff`, `repset-diff`, `schema-diff` and
  `table-repair` as well as the mtree commands. Set `postgres.max_parallel_workers_per_gather` in `ace.yaml` to
  allow them again, or to `-1` to leave the server's own setting in place.
- **`table-diff --output html` was killed by the OOM killer on large diffs.**
  The HTML writer built the whole report in memory: a copy of the diff as
  JSON, the markup of every row, and the final document in one buffer. With
  several kilobytes of markup per row, a diff of 493,200 rows used about 4 GB
  before the process was killed.
  The writer now streams the report to disk one row at a time. It also shows
  at most `max_html_rows` rows for each node pair (default `10000`, set in
  `table_diff` and `mtree.diff` in `ace.yaml`, or with `--max-html-rows`),
  because a report with hundreds of thousands of rows is too large for a
  browser anyway. A truncated report says so at the top and in each node pair
  section. A repair plan built in it has rules only for the rows shown and
  `default_action: skip`, so `table-repair` does not change the rows that the
  report did not show; the YAML starts with a comment that says this. With
  three or more nodes this holds per key only: a plan rule is not tied to a
  node pair, so it also acts on a key that the report hides in another pair.
  The JSON report is not changed and always contains every row.
- **HTML report: repair plans named the wrong rows for some primary keys.**
  The page script read keys as JavaScript numbers, so a bigint above 2^53
  could name the neighbouring row, and a text key such as `"007"` became the
  number 7 and matched nothing. A text key with the character U+0085 also
  named the wrong row: YAML reads it as a line break and turned it into a
  space, and it did the same in the text of a custom row. The plan now uses
  the keys exactly as the diff file has them, and writes U+0085, U+2028 and
  U+2029, which YAML also reads as line breaks, as `\u` escapes.
- **HTML report: repair plans used node names where `table-repair` expects
  `n1` or `n2`.** In `apply_from`, `coalesce_priority` and the
  `pick_freshest` tie, `n1` and `n2` mean the first and second node of each
  pair, but the plan wrote the node names. With nodes named anything else,
  `table-repair` rejected the plan, and for a pair such as `n2/n3` a node name
  could be read as the wrong node of the pair.
- **HTML report: a repair plan built from selected rows also repaired the
  rows that were not selected.** Its `default_action` was `keep_n1`, and
  `table-repair` rejected the whole plan when an unselected row was missing
  on the first node of its pair. The plan now has `default_action: skip`, so
  `table-repair` changes only the selected rows.
- **HTML report: the action chosen for a row was lost when its key held a
  quote or a backslash.** The page looked up the row's control with the raw
  key in a CSS selector. A quote made building the plan fail, and a backslash
  matched no control, so the plan used the default action instead.
- **HTML report: rows with primary keys that mix numbers and text were sorted
  in a different order on each run.** The key comparison now puts numbers
  before text, so the order is stable.
- **Spock `add_node` failed on clusters where `mtree init` had been run.**
  `mtree init` created a `#` operator on `bytea_xor` without a schema name, so
  it landed in `public` while the function stayed in the ACE schema. Spock's
  node join dumps the source with `pg_dump --exclude-schema=pgedge_ace`, which
  kept the operator but dropped the function, so the restore failed with
  `schema "pgedge_ace" does not exist` and the new node never finished joining.
  ACE now calls `bytea_xor` directly and no longer creates the operator.
  Clusters initialized by an earlier version still have the operator.

  **Upgrading:** the leftover operator does not affect ACE; existing Merkle
  trees keep working after the upgrade. It only matters for Spock `add_node`,
  which fails while the operator exists. Once every host running ACE has been
  upgraded (earlier versions still use the operator), run this on each node to
  list the command that drops it:

  ```sql
  SELECT format('DROP OPERATOR %I.%s(%s, %s);', n.nspname, o.oprname,
                o.oprleft::regtype, o.oprright::regtype)
  FROM pg_operator o
  JOIN pg_namespace n ON n.oid = o.oprnamespace
  WHERE o.oprname = '#'
    AND o.oprcode = to_regprocedure('pgedge_ace.bytea_xor(bytea,bytea)');
  ```

  Run each command it prints as the operator's owner or a superuser. No rows
  means the node is ready for `add_node`. Replace `pgedge_ace` if you set a
  different `mtree.schema`. If you later roll back to an earlier ACE, recreate
  the operator on each node with
  `CREATE OPERATOR public.# (LEFTARG = bytea, RIGHTARG = bytea, PROCEDURE = pgedge_ace.bytea_xor);`

  `ace mtree init` also drops the operator on the nodes it runs on, but
  re-running init resets change tracking: changes not yet applied to the
  Merkle trees are lost. Don't re-run it just to remove the operator unless
  you plan to rebuild the trees.

### Security
- **Reports and the task database were readable by every local user.** ACE
  created diff, repair, dry-run and HTML reports, stale-skip logs, the
  `reports/` directories and `ace_tasks.db` with the mode the umask allowed,
  usually 0644, and the reports hold rows copied from the compared tables.
  ACE now sets 0600 on these files and 0700 on the directories, also on a
  file left by an earlier version when it writes it again. Files written by
  earlier versions keep their mode until then; restrict them by hand.
- Updated Go dependencies to address recent CVEs.
- **ACE is built with Go 1.26.10.** ACE 2.1.1 was built with Go
  1.26.5. The newer Go has security fixes to `crypto/tls`, `net/http`,
  `net/url`, `encoding/asn1` and `os`, and makes `crypto/x509` reject
  certificate chains through the compromised eMudhra intermediate CAs
  (CVE-2026-111943).

## [v2.1.1]

### Added
- **`repair` can now resolve `pick_freshest` by spock `commit_ts`
  (latest-commit-wins).** `pick_freshest` previously only compared ordinary data
  columns (e.g. `updated_at`); keying it on `commit_ts` silently fell back to
  `tie` because that field is held in the diff's spock metadata, not the row. It
  now resolves the key from row data or metadata, so a plan can keep the side
  with the newer commit timestamp. See the latest-commit-wins repair example.

### Changed
- **`mtree build` on an empty table now fails with a clear message.** A table
  with 0 rows on every node previously errored with a misleading "could not
  determine a reference node" (as if row-estimate collection had failed). It now
  reports that the table is empty and to add data before building, and correctly
  distinguishes an all-empty table from an actual estimate failure.

### Fixed
- **`mtree table-diff` could report divergent nodes as identical (silent
  false-negative).** Leaf hashing used a closed (`<=`) upper bound, so rows on
  block boundaries were hashed into two adjacent leaves; the XOR-based parent
  hash then cancelled the duplicate siblings, letting the same primary key with
  *different* non-key data produce matching root hashes — the core UPDATE-UPDATE
  conflict active-active clusters produce. Leaf hashing now uses an exclusive
  (`<`) upper bound, so each row belongs to exactly one leaf. **Merkle trees
  built before this fix must be rebuilt (`mtree build`).**

## [v2.1.0]

This release focuses primarily on Merkle tree functionality.

### Added
- `--version` / `-V` flag to print the ACE version. Works without an
  `ace.yaml` present.
- `max_diff_rows` cap for `mtree table-diff` (mtree → diff, default 1000000,
  0 = unbounded). Previously the Merkle-tree engine collected every differing
  row in memory, so a heavily diverged table could OOM the process. A capped
  run is flagged in the report and warned about, matching `table-diff`.
- `mtree table-diff` and `mtree update` can now run while `mtree listen` is
  active. Nodes whose replication slot is busy skip the CDC refresh
  (best-effort, comparing against the tree the listener keeps warm) instead of
  failing with SQLSTATE 55006; skipped nodes are listed in the diff report
  under `cdc_skipped_nodes`.
- `--cdc-timeout` flag on `mtree update` and `mtree table-diff` to override the
  CDC drain budget per invocation.
- New configuration keys under mtree → cdc: `cdc_flush_batch_size`,
  `adaptive_drain_fraction`, and `adaptive_drain_min_changes`.

### Changed
- **CDC drain now absorbs large transactions instead of forcing a rebuild.** A
  bounded `mtree update` / `mtree table-diff` drain applies changes in
  sub-batches (`cdc_flush_batch_size`, default 10000) and buffers only primary
  keys, so memory scales with key size — not row width — regardless of
  transaction size. The previous hard `MaxBufferedChanges` cap (which erred and
  recommended a rebuild) is removed.
- **Heavily-updated tables escalate to a bulk rehash.** When a bounded drain
  decodes more UPDATEs for a table than
  `max(adaptive_drain_min_changes, adaptive_drain_fraction × row estimate)`
  (defaults 1000 / 0.01), all of the table's blocks are marked dirty once and
  rehashed in bulk instead of tracked per change, keeping drain time flat
  rather than linear in the backlog (measured 16.85s → 2.13s for a 250k-row
  backlog on a 2M-row table). Correctness is unaffected — hashes are always
  recomputed from live table data. Set `adaptive_drain_fraction: -1` to
  disable.
- `mtree update` / `mtree table-diff` drain CDC streams for all nodes
  concurrently and stop as soon as the server confirms the target LSN, instead
  of sequentially with a fixed ~1s idle timeout per node (measured 3.4s → 1.2s
  for a no-change diff on a 3-node cluster).
- `table-diff` applies `max_diff_rows` per node pair instead of as one budget
  shared across all pairs. On clusters with more than two nodes, one pair's
  divergence no longer starves the others; note the worst-case report size is
  now `max_diff_rows × number of pairs`.
- Bounded drains apply synchronously so the slot's confirmed LSN never advances
  ahead of durably-applied work; a crash mid-drain is recovered by re-streaming
  the in-flight transaction on the next run.
- `cdc_processing_timeout` default raised from 30s to **300s** (a timeout now
  means "re-run or raise", since drain progress is durable).

### Fixed
- **`mtree table-diff` could report divergent nodes as identical (silent
  false-negative).** Leaf hashing used a closed (`<=`) upper bound, so rows on
  block boundaries were hashed into two adjacent leaves; the XOR-based parent
  hash then cancelled the duplicate siblings, letting the same primary key with
  *different* non-key data produce matching root hashes — the core UPDATE-UPDATE
  conflict active-active clusters produce. Leaf hashing now uses an exclusive
  (`<`) upper bound, so each row belongs to exactly one leaf. **Merkle trees
  built before this fix must be rebuilt (`mtree build`).**
- **A bounded CDC drain could silently under-report divergence.** The drain
  treated a 1-second idle timeout as "caught up", so a node with a large
  backlog could leave its Merkle tree stale and the diff would report the
  tables as identical despite millions of differing rows. The drain now stops
  only once it has verifiably reached the target LSN, and fails with an
  actionable error otherwise.
- Merkle-tree diffs missed rows lying beyond the reference node's largest
  primary key (the open-ended tail range was never queried). A subsequent
  `table-repair` could then delete rows instead of converging the nodes.
- Phantom "trees differ … TABLES MATCH" results after clean replication. The
  drain target could sit beyond the WAL flush pointer under asynchronous
  commit (as used by spock apply), leaving subscriber trees stale behind
  already-visible data, and a drain could stop mid-transaction and skip it
  permanently. Both causes are fixed, and diffs now self-heal stale leaves by
  rehashing them from live data (reported as `stale_blocks_refreshed` in the
  summary) instead of leaving a contradictory verdict.
- Diff reports produced by the Merkle-tree engine are now repairable for the
  same column types as the classic engine. Time, uuid, interval, money,
  geometric, network, range, bit, enum, and xml values previously reached the
  report as raw driver structs or Go-formatted text, aborting the entire
  repair batch on the first unparseable value. Both engines now fetch and
  normalise values identically (as PostgreSQL text forms).
- `spock-diff` failed outright against spock clusters (OID scan errors, NULL
  replication-set names) and matched reciprocal subscriptions by
  reconstructing default names. Subscriptions are now matched by origin node,
  so renamed subscriptions compare correctly.
- `mtree init` created the replication slot before the publication commit was
  durable, which could later fail `mtree table-diff` with `publication
  "ace_mtree_pub" does not exist` (SQLSTATE 42704). Init now orders the
  publication strictly before the slot. Previously-broken installs are
  repaired with `mtree teardown` + `init` + `build`.
- ACE connections now disable spock DDL replication and repset auto-add, so
  ACE's per-node metadata objects no longer replicate to peer nodes (which
  caused cross-node races and leaked `ace_cdc_metadata` into default
  replication sets). No effect on vanilla PostgreSQL.
- `mtree build` could hang instead of reporting a per-node error, and leaked
  connection pools when it aborted early.
- `mtree table-diff` / `mtree update` on a table whose tree was never built
  now fail fast with a message pointing at `ace mtree build`, instead of
  draining the replication stream and erroring with "no rows in result set".
- Clusters upgraded from older versions whose `ace_cdc_metadata` table predates
  the `pub_commit_lsn` column no longer fail at CDC startup; ACE warns and
  continues, and the next `mtree init` adds the column.
- A bounded drain now fails with a clear, actionable error when a tracked
  table's `REPLICA IDENTITY` exposes no primary key, instead of panicking.

## [v2.0.0] - 2026-04-22

### Added
- **Native PostgreSQL support.** `table-diff`, `table-repair`, and Merkle tree
  operations now work on vanilla PostgreSQL (14+) without the spock extension.
  ACE auto-detects whether spock is installed on each node and branches
  accordingly; `spock-diff` and `repset-diff` return a clear error when spock
  is not present.
- Native PG alternatives for replication origin and slot LSN queries using
  `pg_subscription` and `pg_replication_origin` catalog tables.
- `--against-origin` now works on native PG logical replication setups by
  resolving replication origin IDs to subscription names.
- Integration test suite for native PostgreSQL covering table-diff, table-repair
  (unidirectional, bidirectional, fix-nulls, dry-run), Merkle tree operations,
  and origin-tracked replication with repair.

### ⚠️ Breaking Change
- **Default `mtree.schema` changed from `"spock"` to `"pgedge_ace"`.** If you have
  been using Merkle tree operations (`mtree build`, `mtree diff`, continuous CDC)
  in prior versions, your existing metadata tables live in the `spock` schema. To
  preserve compatibility, set `schema: "spock"` in the following locations:
  - `ace.yaml` → `mtree.schema`
  - `visualise.sh` → `-S spock` flag (or edit the default in the script)

### Changed
- ACE schema name in SQL templates is now quoted with `pgx.Identifier.Sanitize()`
  to prevent SQL breakage with non-simple schema names (e.g., mixed case,
  hyphens).
- `spock.xact_commit_timestamp_origin()` replaced with the standard PostgreSQL
  function `pg_xact_commit_timestamp_origin()` in the `--against-origin` filter.
  The two are functionally identical (spock's implementation is a thin wrapper
  around the same PG core function).
- Spock detection is now per-node and lazy, supporting mixed clusters where some
  nodes have spock and others do not.
- `SpockNodeNames` renamed to `NodeOriginNames` throughout the codebase to
  reflect dual-mode (spock + native PG) usage.

### Fixed
- Recovery-mode auto-selection (`autoSelectSourceOfTruth`) silently used native
  PG LSN queries on spock clusters because the connection pool was stored after
  `fetchLSNsForNode` returned instead of before.
- `aceSchema` template function used `config.Cfg` (not thread-safe) instead of
  `config.Get()`, risking data races during concurrent SIGHUP reloads.
- `repset-diff` child table-diff tasks did not inherit the parent's TaskStore,
  causing each to open its own SQLite connection.
- `isSpockAvailable` swallowed errors, causing callers to silently fall back to
  native PG mode on detection failures.
- Native PG subscription matching used LIKE substring patterns that could
  collide on similar node names (e.g., `n1` matching `n10`); now uses regex
  word boundaries.

## [v1.9.0] - 2026-04-17

### Added
- `--until` flag for `mtree` build/diff commands to bound operations by commit timestamp. 

### Changed
- Switched SQLite driver from cgo `mattn/go-sqlite3` to pure-Go `modernc.org/sqlite`. Enables fully static binaries on every platform and fixes a latent bug where darwin/windows builds silently dropped the sqlite driver at runtime.

### Fixed
- `table-diff` could OOM when a node became unresponsive mid-run. Workers had no way to stop and would grind through every remaining sub-range (each waiting ~60 s for context deadline), accumulating errors and log output. Added a circuit breaker that short-circuits all workers — including the initial hash phase — as soon as any node error is recorded. Backed by `atomic.Bool` to avoid mutex overhead on the common path.
- `--until` correctly handles frozen rows (NULL commit timestamps after freeze).
- Merkle tree row-hash and fetch-rows queries now quote identifiers via `pgx.Identifier.Sanitize()` instead of interpolating raw qualified names.
- Spock origin filter is validated as an integer via `strconv.Atoi` rather than string-escaped; non-numeric values are rejected.

### Security
- Go directive bumped 1.25.4 → 1.26.0; release builds use Go 1.26.2, resolving stdlib CVEs including CVE-2025-68121 (CRITICAL).
- Upgraded `moby/buildkit` v0.27.1 → v0.28.1 (CVE-2026-33747, CVE-2026-33748).
- Upgraded `go.opentelemetry.io/otel/sdk` + exporters to v1.43.0 (CVE-2026-39882, CVE-2026-39883).
- Upgraded `google.golang.org/grpc` v1.79.1 → v1.80.0 (CVE-2026-33186).
- Switching to distroless/static-debian12 removes libc6 and libssl3 from the image entirely, eliminating the class of CVEs reported against those packages (including CVE-2025-27587).
- GitHub Actions pinned to commit SHAs; `goreleaser` image pinned to v2.15.2.

## [v1.8.1] - 2026-04-10

### Changed
- Prevent overlapping scheduled job runs.
  The scheduler now uses singleton mode so a job that exceeds its
  `run_frequency` will not start a second concurrent instance.

### Fixed
- Fix connection pool leak when table validation fails.
  `RunChecks()` did not close its connection pool on error paths. Leaked
  connections accumulated across scheduled runs — one per failing table
  per tick — and could exhaust database connection limits over time.

- Apply max_connections cap to discovery pools.
  Repset-diff and schema-diff metadata queries now respect the configured
  `max_connections` limit instead of using the pgxpool default.

## [v1.8.0] - 2026-04-08

### Added
- `--max-connections` / `-M` flag for `table-diff`, `repset-diff`, and `schema-diff` to cap the number of database connections per node. Also configurable via `table_diff.max_connections` in `ace.yaml` and the HTTP API. Workers queue for connections when the pool is full rather than failing.

### Fixed
- Connection pool size for `table-diff` (and by extension `repset-diff` and `schema-diff`) was unbounded — defaulting to `max(4, NumCPU)` per node regardless of the concurrency factor. On high-core machines this could exhaust database connections. Pool size is now derived from the concurrency factor (`NumCPU × ConcurrencyFactor`, minimum 4).

### Changed
- Added missing integration tests to CI: repset-diff, schema-diff, Merkle numeric scale invariance, catastrophic single-node failure recovery, and timestamp comparison tests.

## [v1.7.2] - 2026-04-01

### Fixed
- Fix precision loss for large bigint and numeric primary keys during table repair. Previously it was possible that type conversions may cause the incorrect key to be used.

## [v1.7.1] - 2026-03-23

### Added
- End-of-run summary for `schema-diff` and `repset-diff` listing identical, skipped, differed, missing, and errored tables with error reasons.

### Changed
- `schema-diff` and `repset-diff` now query tables from all nodes and report tables not present on every node, instead of silently using only the first node's table list.  still compared across all nodes.
- `repset-diff` reports asymmetric repset membership when a table is in the repset on some nodes but not others.

### Fixed
- `schema-diff` and `repset-diff` silently excluded tables that failed during per-table comparison (e.g. missing primary key). Failed tables now appear in the summary with the error reason, and the task status is set to FAILED.

## [v1.7.0] - 2026-03-18

### Added
- `table-repair --preserve-origin` flag to preserve replication origin node ID, LSN, and per-row commit timestamps during repair operations. Repaired rows retain the original source node's origin metadata instead of being stamped with the local node's identity, preventing replication conflicts when a failed node rejoins the cluster. Upserts are grouped by (origin, timestamp) into separate transactions to satisfy PostgreSQL's per-transaction replication origin session constraint; deletes commit in a preceding transaction.
- Runtime configuration reload via SIGHUP for all long-running ACE modes. The scheduler waits for in-flight jobs to complete before swapping config; the API server reloads immediately, including mTLS security config (CRL and allowed CN list). Works for `ace start`, `ace server`, and `ace start --component=all`.
- End-of-run summary for `schema-diff` and `repset-diff` listing identical, skipped, differed, missing, and errored tables with error reasons.

### Changed
- CLI migrated from urfave/cli v2 to v3 for native interspersed flag support, allowing flags to be placed before or after subcommands.
- Config reads are now thread-safe and snapshotted per HTTP request, per Merkle-tree task, and per CDC replication stream to prevent mid-operation drift during concurrent SIGHUP reloads.
- mTLS certificate validator is swapped atomically on SIGHUP using `atomic.Pointer` for lock-free reads on the request path.
- `schema-diff` and `repset-diff` now query tables from all nodes and report tables not present on every node, instead of silently using only the first node's table list.  still compared across all nodes.
- `repset-diff` reports asymmetric repset membership when a table is in the repset on some nodes but not others.

### Fixed
- `repset-diff` was not working. Fixed and added tests.
- `schema-diff --skip-tables` now actually filters tables. Schema-qualified names (e.g. `myschema.mytable`) are also accepted; the schema prefix is validated against the target schema and stripped for matching.
- Replication origin LSN lookup rewritten to join through `spock.subscription` and `spock.node` instead of a broken LIKE pattern that never matched.
- `executeUpserts` no longer calls `resetReplicationOriginSession` before `tx.Commit()`, which was clearing the origin from WAL commit records.
- Unexpected scheduler exit in the SIGHUP reload loop is now handled gracefully.
- `schema-diff` and `repset-diff` silently excluded tables that failed during per-table comparison (e.g. missing primary key). Failed tables now appear in the summary with the error reason, and the task status is set to FAILED.

## [v1.6.0] 2026-02-25

### Changed
- To accommodate value comparison fix below, changed row hash algorithm and added algorithm versioning
    - If using Merkle Trees, it will automatically update to the new format when detected.
      Alternatively, you can reinitialize the trees.
- Batch concat_ws calls to support tales with 100+ columns
- Avoid extra memory usage when writing JSON table diff to output file

### Fixed
- Fixed OOM in recursive diff by limiting goroutine concurrency
- Fixed column comparisons with equal values but different scales (e.g., 3000.00 vs 3000.0).
- Fixed timestamp without timezone column value repair
- Close connections in table diff sooner

## [v1.5.5] - 2026-02-12

### Changed
- Change --concurrency-factor from int multiplier to float64 CPU ratio. The number of workers is based on the number of cores times this factor. The default is now 0.5.

## [v1.5.4] - 2026-01-28

### Changed
- Add 3rd party license notice

## [v1.5.3] - 2026-01-15

### Changed
- Update copyrights to 2026

### Fixed
- UUID data type handling for table diff and repair fixed.

## [v1.5.2] - 2025-12-30

### Added
- Repair plans can set `allow_stale_repairs: false` per action to skip repairs when the target row has a newer commit timestamp than the diff snapshot, with skipped rows logged to `reports/<YYYY-MM-DD>/stale_repair_skips_<HHMMSS.mmm>.json`.
- HTTP API documentation plus an OpenAPI 3.1 spec covering async task endpoints.
- Certificate/mTLS setup guide for the HTTP API server and Postgres client cert auth.

### Changed
- Documentation navigation now links the HTTP API docs, certificate guide, and OpenAPI spec.

## [v1.5.1] - 2025-12-22

### Changed
- Advanced repair terminology updated from `--repair-file` to `--repair-plan` across CLI/docs and HTML diff report export text.

## [v1.5.0] - 2025-12-18

### Added
- Advanced repair plans (`--repair-file`) for `table-repair`, including rule-based actions, row overrides, and custom rows, plus new docs and examples.
- Catastrophic node failure recovery workflow: `table-diff --against-origin` with optional `--until` fencing and `table-repair --recovery-mode` auto-selecting a source of truth using Spock origin/slot LSNs.
- HTML diff reports can now build and export starter repair plans with bulk actions, custom helpers, and copy/download controls.

### Changed
- Table filters are applied inline (no filtered views), and diff summaries now record the effective filter that combines table filters with origin/until constraints.
- Spock origin identifiers in diff metadata are resolved to node names when available.

### Fixed
- Dockerfile honors `TARGETARCH` for multi-arch builds.
- Repair-plan row overrides now compare numeric primary keys reliably.

## [v1.4.2] - 2025-12-03

### Added
- Installation guide covering `go install`, release tarballs, and a Docker quickstart that links to the full container docs.

### Changed
- CLI entrypoint moved from `cmd/server` to `cmd/ace`, so `go install github.com/pgedge/ace/cmd/ace@…` produces an `ace` binary (no more `server`).
- GoReleaser, README build snippets, and helper scripts updated to the new `cmd/ace` path.

### Fixed
- Avoids user confusion where `go install` previously emitted a `server` binary.

## [v1.4.1] - 2025-12-03

### Added
- `table-repair --fix-nulls` mode (with dry-run support) to cross-fill NULL-only drifts without a single source-of-truth, plus broader datatype coverage (arrays, JSON/JSONB, bytea, intervals) and dedicated integration tests.
- CDC can run snapshot-style drains to the current WAL flush LSN, periodically flushes metadata via the new `mtree.cdc.cdc_metadata_flush_seconds` setting, and exposes `--skip-cdc` to bypass replication updates before Merkle diffs.
- Documentation updates: Docker usage guide (GHCR images, config generation, ephemeral and long-running modes), design docs promoted into the docs nav, and mermaid diagrams enabled for architecture pages.

### Changed
- Connection pool lifecycle and privilege handling tightened across CLI/API paths; API handlers now require client roles, repairs set roles per transaction, and connection options avoid unnecessary privilege drops.
- Table-diff now records the base table and table filter in diff summaries, cleans up filtered materialized views automatically, and handles JSON/bytea/interval/array casting more defensively.

### Fixed
- CDC processing handles slot `confirmed_flush_lsn` fallbacks, stops once it reaches the caller’s high-water mark, and flushes metadata during/after streaming to avoid re-chasing new WAL.
- Table-repair validates diff-file schema/table metadata, enforces consistent column definitions across nodes, and closes connection pools reliably across all repair paths.

## [v1.4.0] - 2025-11-24

### Added
- REST API server secured with mutual TLS (configurable allowed CNs and optional CRL) that runs table-diff, table-rerun, table-repair, schema/repset/spock diffs, and Merkle tree init/build/update/diff/teardown as tracked tasks in a SQLite-backed store; runnable via `ace server` or `ace start --component api`.
- Client certificate authentication for PostgreSQL connections via the new `cert_auth` settings, allowing ACE to use user cert/key/CA pairs instead of passwords when talking to mTLS-secured nodes.
- `max_diff_rows` guardrail for table-diff runs (configurable in `ace.yaml` or API payloads) that stops comparisons once the threshold is hit and marks JSON/HTML reports when early termination occurs.

### Changed
- All CLI commands now expose short flag aliases and updated command reference docs; `ace start` also gained a `--component` selector to run just the scheduler, just the API server, or both.
- Release automation and packaging were reworked: GoReleaser now builds CGO-enabled Linux binaries (amd64/arm64) alongside non-CGO macOS/Windows artifacts, and a GitHub Actions workflow publishes tagged releases.

### Fixed
- Table filters now create deterministic, sanitised filtered view names per task to avoid collisions and invalid identifiers when `--table-filter` is used.

## [v1.3.5] - 2025-11-06

### Added
- Background task scheduler capable of running table-diff, schema-diff, and repset-diff jobs on a cron or fixed interval cadence, including run-on-start semantics and shared job definitions.
- Persistent SQLite-backed task store that records job metadata, execution status, and timing so schedules and operators have historical visibility.
- `default_cluster` config option plus supporting docs to eliminate the need to pass the cluster name on every CLI invocation once set.
- Official multi-stage Dockerfile that fetches a published ACE release tarball, installs it into a distroless base image, and wires up `/etc/ace/ace.yaml`.
- Comprehensive Go API and scheduling documentation covering the new automation flows.

## [v1.3.4] - 2025-10-22

### Fixed
- `ace --help`, `ace help …`, `ace config init`, and `ace cluster init` now skip configuration checks, so bootstrapping ACE no longer fails when `ace.yaml` is missing.
- All other commands still abort early with a clear error if a config file is not found, making misconfiguration obvious.

## [v1.3.3] - 2025-10-21

### Added
- Native support for PostgreSQL `pg_service.conf` files (including `ACE_PGSERVICEFILE` and `PGSERVICEFILE` overrides) so ACE can auto-discover cluster and node definitions without JSON stubs.

### Changed
- Service-file parsing merges base and per-node settings, validates required host/database attributes, and respects node filters before running diffs.
- Updated CLI options and documentation to explain the new service-file workflow.

## [v1.3.2] - 2025-10-18

### Changed
- Configuration discovery now walks `ACE_CONFIG`, the working directory, `$HOME/.config/ace/ace.yaml`, and `/etc/ace/ace.yaml`, dramatically simplifying shared installs.
- When no config file is present, ACE exits immediately with `config file 'ace.yaml' not found`, preventing confusing downstream failures.

## [v1.3.1] - 2025-10-17

### Added
- HTML diff report output (paired with JSON/CSV) that presents per-node summaries, highlights differing cells, and bundles metadata for sharing with stakeholders.

### Changed
- Table-diff runtime received major performance optimisations: per-task contexts, parallel leaf-hash recomputation, and more efficient goroutine usage cut latency for large tables.
- GoReleaser settings were updated so the new artifacts ship with every tagged release.

## [v1.3.0] - 2025-09-30

### Added
- Merkle tree subsystem (init/build/update/listen/table-diff/teardown) that maintains per-table rolling hashes to detect drift without rescanning entire relations.
- CDC listener now streams from PostgreSQL’s native `pgoutput` plugin for lower overhead Merkle updates.
- Automatic Merkle range split/merge plus transactional writes keep trees balanced and consistent as workloads fluctuate.
- Merkle objects moved into the dedicated `spock` schema and a `visualise.sh` helper script renders tree hierarchies for debugging.
- Additional docs and integration tests covering Merkle workflows and a key boundary-calculation fix for accurate diff windows.

## [v1.2.0] - 2025-07-23

### Added
- Centralised logger abstraction adopted across the CLI/server so every module emits consistent, leveled output.
- Shared helper functions consolidated into `pkg/common/utils.go`, reducing duplication and paving the way for future configuration improvements.
- GitHub Actions CI now runs the full integration test suite on every push and pull request.

### Changed
- Repository licensing and documentation were aligned with PostgreSQL License requirements: added LICENSE, propagated headers to all files, and reorganised long-form API docs.

## [v1.1.0] - 2025-07-16

### Added
- `schema-diff` for whole-schema comparisons (with optional per-table diffs) plus a DDL-only inspection mode.
- `repset-diff` to iterate table-diff across all tables in a replication set and aggregate the findings.
- `spock-diff` to validate Spock metadata, slots, and replication state across nodes.
- `table-rerun` to re-check only the rows captured in a previous diff report and confirm whether repairs succeeded.
- Diff reports now include commit timestamps and origin metadata for better provenance tracking.

## [v1.0.0] - 2025-06-30

### Added
- Initial ACE release featuring `table-diff` with rich tuning flags (block size, concurrency, compare units, table filters, and JSON/CSV output).
- `table-repair` workflow that consumes a diff report and applies repairs with safeguards such as dry-run, insert-only/upsert-only, and trigger controls.
- Baseline configuration workflow using `ace.yaml` plus cluster definitions, establishing the foundation for subsequent automation.
