#!/usr/bin/env python3
#
# Run ACE on two nodes that hold the regression database and check what it
# reports against a reference result computed here with plain SQL.
#
# The reference result for a table with a primary key: read every row on
# each node as (key text, row text) under the same output settings that ACE
# sets on its connections, and count the keys that are on one node only or
# have a different row text. The row text is made of value::text of each
# column that is not generated, in the order of the column names.
# table-diff and mtree table-diff must report "match" when the count is 0,
# and otherwise "diff" with the same number of differences. A table without
# columns or a primary key, a table whose primary key has a generated
# column, a table with other key or other columns on the two nodes, or a
# table on one node only, must give the error that names this problem.
# A table is only the rows that it stores itself. table-diff of a partitioned
# table or of an inheritance parent compares each table of its tree that
# stores rows, so it must give the same counts of matching, differing, missing
# and failed tables as the reference results of these tables.
# Every command must end within the time limit and without a panic.
#
# The result of a diff command comes only from its exit code and its run
# summary file, not from its log.
#
# schema-diff --ddl-only and --compare=structure have no reference: they
# must report no differences when both nodes run the same major version,
# and must end cleanly in any case. The data mode of schema-diff must give
# the same counts of matching, differing, missing and failed tables as the
# reference results.
#
# blockmap runs after all other commands. A table that blockmap build
# accepts must give the reference result with blockmap table-diff, and
# table-diff must use the block lists. A table that build refuses must get
# an error that names the problem.
#
# Results that differ from the expected ones and are known are listed in
# known.tsv. Any other difference fails the run, and so does a line in
# known.tsv that no longer matches what ACE does.

import argparse
import collections
import concurrent.futures
import json
import os
import re
import shutil
import subprocess  # nosec B404 - the test runs psql and ace
import sys
import time

# The output settings that ACE sends in the startup packet of every
# connection (internal/infra/db/auth.go). The reference reads the rows with
# the same settings, so its text is the text ACE compares.
PINNED = {
    "client_encoding": "UTF8",
    "datestyle": "ISO, MDY",
    "intervalstyle": "postgres",
    "timezone": "UTC",
    "extra_float_digits": "3",
    "bytea_output": "hex",
    "lc_monetary": "C",
    "standard_conforming_strings": "on",
    "search_path": "public",
}

CLUSTER = "rg"
# Outcomes that always fail a check and cannot be listed in known.tsv.
HARD = ("hang", "panic", "killed")
COMMANDS = ("table-diff", "mtree", "schema-diff", "blockmap")
# The names in the command column of results.tsv and known.tsv, by the
# --commands value that runs them.
RESULT_COMMANDS = {
    "table-diff": ("table-diff",),
    "mtree": ("mtree-init", "mtree-build", "mtree-diff", "mtree-drop", "mtree-teardown"),
    "schema-diff": ("schema-ddl", "schema-struct", "schema-data"),
    "blockmap": ("bmap-init", "bmap-build", "bmap-diff", "bmap-update", "bmap-drop", "bmap-teardown"),
}
# Blocks of 10 rows give several blocks even in small tables.
BMAP_BLOCK_SIZE = 10
NODES = ("n1", "n2")

# User tables and partitioned tables: the qualified name, the schema name as
# it is in the catalog, the primary key columns, if any, whether the table is
# partitioned, the qualified names of the tables of its tree that store rows
# (the table itself, its partitions and its inheritance children), the names
# of the columns that are not generated, and the generated columns of the
# primary key. Each table is one JSON array on one line, so a name with any
# character in it is read back as it is.
TABLES_SQL = r"""
SELECT json_build_array(
         format('%I.%I', n.nspname, c.relname),
         n.nspname,
         coalesce((SELECT json_agg(a.attname ORDER BY k.ord)
                   FROM pg_constraint p,
                        unnest(p.conkey) WITH ORDINALITY AS k(attnum, ord),
                        pg_attribute a
                   WHERE p.conrelid = c.oid AND p.contype = 'p'
                     AND a.attrelid = c.oid AND a.attnum = k.attnum), '[]'::json),
         c.relkind = 'p',
         (WITH RECURSIVE tree AS (
              SELECT c.oid
            UNION
              SELECT i.inhrelid FROM tree JOIN pg_inherits i ON i.inhparent = tree.oid)
          SELECT coalesce(json_agg(format('%I.%I', tn.nspname, tc.relname)), '[]'::json)
          FROM tree JOIN pg_class tc ON tc.oid = tree.oid
                    JOIN pg_namespace tn ON tn.oid = tc.relnamespace
          WHERE tc.relkind = 'r' AND tc.relpersistence <> 't'),
         coalesce((SELECT json_agg(a.attname) FROM pg_attribute a
                   WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
                     AND a.attgenerated = ''),
                  '[]'::json),
         coalesce((SELECT json_agg(a.attname ORDER BY k.ord)
                   FROM pg_constraint p,
                        unnest(p.conkey) WITH ORDINALITY AS k(attnum, ord),
                        pg_attribute a
                   WHERE p.conrelid = c.oid AND p.contype = 'p'
                     AND a.attrelid = c.oid AND a.attnum = k.attnum
                     AND a.attgenerated <> ''), '[]'::json))
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'p')
  AND c.relpersistence <> 't'
  AND n.nspname NOT IN ('pg_catalog', 'information_schema')
  AND n.nspname !~ '^pg_toast'
ORDER BY n.nspname, c.relname;
"""

Table = collections.namedtuple("Table", "schema key partitioned stores columns generated_key")
# also: other outcomes that are right too (see reference()).
Ref = collections.namedtuple("Ref", "outcome diffs rows note also", defaults=((),))


class PsqlTimeout(Exception):
    """A query of the test itself did not end in time; the run fails."""


class Node:
    def __init__(self, name, port, psql, timeout):
        self.name = name
        self.port = port
        self.psql_bin = psql
        self.timeout = timeout

    def env(self):
        env = dict(os.environ)
        # The options of a service would win over PGOPTIONS; the connection
        # string below names the server, so no service is used.
        env.pop("PGSERVICE", None)
        env["PGOPTIONS"] = " ".join(
            "-c %s=%s" % (k, v.replace(" ", "\\ "))
            for k, v in PINNED.items() if k != "client_encoding")
        env["PGCLIENTENCODING"] = PINNED["client_encoding"]
        return env

    def psql(self, script, variables=None, check=True):
        """Run a psql script; return (exit code, output bytes, error text).

        The script is a fixed text. Names reach it only as psql variables
        (-v), and the server turns them into identifiers, so no SQL is
        built from strings here.
        """
        # hostaddr is set too: values given here win over PGHOSTADDR and
        # a service file, so no other server can get these queries.
        conninfo = ("host=127.0.0.1 hostaddr=127.0.0.1 port=%d user=postgres dbname=regression"
                    % self.port)
        cmd = [self.psql_bin, "-X", "-q", "-A", "-t", "-v", "ON_ERROR_STOP=1",
               "-d", conninfo, "-f", "-"]
        for name, value in (variables or {}).items():
            cmd += ["-v", "%s=%s" % (name, value)]
        # A fixed argument list and no shell; the programs come from the
        # command line of this script.
        try:
            p = subprocess.run(cmd, input=script.encode(), env=self.env(),  # nosec B603 # nosemgrep
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                               timeout=self.timeout)
        except subprocess.TimeoutExpired as e:
            raise PsqlTimeout("%s: no result after %d s" % (self.name, self.timeout)) from e
        err = p.stderr.decode(errors="replace")
        if check and p.returncode != 0:
            raise RuntimeError("%s: %s" % (self.name, err.strip()))
        return p.returncode, p.stdout, err


def list_tables(node):
    _, out, _ = node.psql(TABLES_SQL)
    tables = {}
    # JSON escapes a line feed inside a string, so only LF ends a record;
    # splitlines() would also split at other line breaks in a name.
    for line in out.split(b"\n"):
        if line:
            name, schema, key, partitioned, stores, columns, generated_key = json.loads(line)
            tables[name] = Table(schema, key, partitioned, stores, sort_columns(columns), generated_key)
    return tables


def sort_columns(columns):
    """Return the column names in the order that ACE uses on every node: by
    the bytes of the UTF8 names (queries.SortColumns)."""
    return sorted(columns, key=lambda c: c.encode("utf-8"))


# Every row of a table as (key text, row text), with value::text of each
# column, as ACE compares the values. The key columns and the columns
# come as JSON arrays of names (psql variables key and columns), the
# server makes the COPY command from them and runs it with \gexec. A NULL
# and an empty string give different texts in a ROW.
REFERENCE_SQL = r"""
SELECT format('COPY (SELECT ROW(%s)::text, ROW(%s)::text FROM ONLY %s t) TO STDOUT',
              (SELECT string_agg(format('t.%I::text', k.name), ', ' ORDER BY k.ord)
               FROM json_array_elements_text(:'key'::json) WITH ORDINALITY AS k(name, ord)),
              (SELECT string_agg(format('t.%I::text', c.name), ', ' ORDER BY c.ord)
               FROM json_array_elements_text(:'columns'::json) WITH ORDINALITY AS c(name, ord)),
              :'table'::regclass)
\gexec
"""

# Delete the first row of a table in heap order. Triggers and foreign keys
# do not fire with session_replication_role = replica.
# What mtree init and mtree build leave on a node after mtree teardown. The
# names are the defaults of ace.yaml. The result is empty when nothing is
# left.
TEARDOWN_LEFT_SQL = r"""
SELECT concat_ws(', ',
    CASE WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = 'pgedge_ace')
         THEN 'schema pgedge_ace' END,
    CASE WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_publication WHERE pubname = 'ace_mtree_pub')
         THEN 'publication ace_mtree_pub' END,
    CASE WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_replication_slots WHERE slot_name = 'ace_mtree_slot')
         THEN 'slot ace_mtree_slot' END);
"""

# What blockmap init and blockmap build leave on a node after blockmap
# teardown, with the default names of ace.yaml. The result is empty when
# nothing is left.
BMAP_TEARDOWN_LEFT_SQL = r"""
SELECT concat_ws(', ',
    CASE WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = 'pgedge_ace_blockmap')
         THEN 'schema pgedge_ace_blockmap' END,
    CASE WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_publication WHERE pubname = 'ace_blockmap_pub')
         THEN 'publication ace_blockmap_pub' END,
    CASE WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_replication_slots WHERE slot_name = 'ace_blockmap_slot')
         THEN 'slot ace_blockmap_slot' END);
"""

DELETE_SQL = r"""
SET session_replication_role = replica;
SELECT format('DELETE FROM ONLY %1$s WHERE ctid = (SELECT min(ctid) FROM ONLY %1$s) RETURNING 1',
              :'table'::regclass)
\gexec
"""


def reference_rows(node, table, t):
    """Return {key text: [row text, ...]}, or an error string.

    COPY prints one line per row, with newlines and tabs escaped, so a line
    split is safe.
    """
    variables = {"table": table, "key": json.dumps(t.key), "columns": json.dumps(t.columns)}
    try:
        rc, out, err = node.psql(REFERENCE_SQL, variables, check=False)
    except PsqlTimeout as e:
        return str(e)
    if rc != 0:
        return err.strip().splitlines()[-1] if err.strip() else "psql failed"
    rows = collections.defaultdict(list)
    for line in out.split(b"\n"):
        if line:
            k, _, v = line.partition(b"\t")
            rows[k].append(v)
    return rows


# The errors for a table on one node, in the order that gives the reference
# outcome when the two nodes have different ones.
REFUSALS = ("missing", "generated-key", "no-columns", "no-pk")


def refusal(t):
    """Return the error that ACE gives for the table of one node, or None.

    ACE does not compare generated columns, so it cannot find a row by a
    primary key with a generated column and refuses such a table.
    """
    if t is None:
        return "missing"
    if t.generated_key:
        return "generated-key"
    if not t.columns:
        return "no-columns"
    if not t.key:
        return "no-pk"
    return None


def reference(nodes, name, t1, t2):
    """Return the reference result of the rows that a table stores itself.

    A partitioned table stores no rows, so on a node where the table is
    partitioned it is missing. A table that is partitioned on both nodes and
    has no other problem has the outcome "partitioned"."""
    if not (t1 and t2 and t1.partitioned and t2.partitioned):
        t1, t2 = (None if t and t.partitioned else t for t in (t1, t2))
    # ACE checks the nodes one by one, in no fixed order, and stops at the
    # first node whose table it cannot compare. So the error of either node
    # is right, and no other error is.
    refusals = sorted(set(r for r in (refusal(t1), refusal(t2)) if r), key=REFUSALS.index)
    if refusals:
        note = "on one node only" if refusals[0] == "missing" else ""
        return Ref(refusals[0], None, 0, note, tuple(refusals[1:]))
    if t1.key != t2.key:
        return Ref("schema-mismatch", None, 0, "the primary keys differ")
    if t1.columns != t2.columns:
        # ACE compares rows only when both nodes have the same columns that
        # are not generated, matched by name; the order in the table does
        # not matter.
        return Ref("schema-mismatch", None, 0, "the columns differ")
    if t1.partitioned:
        return Ref("partitioned", None, 0, "")
    r1 = reference_rows(nodes[0], name, t1)
    r2 = reference_rows(nodes[1], name, t2)
    if isinstance(r1, str) or isinstance(r2, str):
        # No ACE result can pass this: the test itself must be fixed.
        return Ref("reference-error", None, 0, r1 if isinstance(r1, str) else r2)
    rows = max(sum(len(v) for v in r1.values()), sum(len(v) for v in r2.values()))
    diffs = sum(1 for k in set(r1) | set(r2) if r1.get(k) != r2.get(k))
    return Ref("match", 0, rows, "") if diffs == 0 else Ref("diff", diffs, rows, "")


def make_differences(node, t1, t2):
    """Delete one row on node in every second table with a primary key.

    When both nodes run the same version, the tables with a primary key
    usually hold the same rows, and ACE would never get to the code that
    reads the rows that differ. Triggers, foreign keys and rules can block
    or extend a delete; DELETE_SQL turns off the first two, and a delete
    that fails is skipped. A delete that does not end in time is returned
    as a failure of the test. Only a table that really lost a row is
    counted: an empty table gives a delete without a row. The reference
    result is computed after this, so it sees what the delete really did.
    """
    names = sorted(n for n in set(t1) & set(t2) if t1[n].key and t2[n].key)
    changed, timed_out = 0, []
    for name in names[1::2]:
        try:
            rc, out, _ = node.psql(DELETE_SQL, {"table": name}, check=False)
        except PsqlTimeout as e:
            timed_out.append((name, str(e)))
            continue
        changed += rc == 0 and out.strip() == b"1"
    return changed, timed_out


ERROR_RE = re.compile(r"\bERRO\b\s*(.*)")
# The lines that the Go runtime prints after a panic or a fatal error: the
# panic message and the first line of a goroutine dump, each at the start of
# a line. The runtime then ends the process with a nonzero exit status, so
# these lines count only in the output of a run that failed: names in a
# normal output can contain the same text.
PANIC_RE = re.compile(r"^(panic: |goroutine \d+ \[)", re.M)
# The error of a table whose columns or primary key differ on two nodes.
SCHEMA_MISMATCH_RE = re.compile(
    r"table '.*' schema differs between nodes|table schemas don't match between nodes")
# A diff command writes its run summary into the work directory, in a file
# with this suffix.
SUMMARY_SUFFIX = ".summary.json"
# The exit codes that match each status of a run summary. The status "error"
# matches any exit code that is not in this map.
STATUS_CODES = {"identical": {0}, "differences": {2, *range(16, 65)}, "partial": {3}}
DIFF_COMMANDS = ("table-diff", "table-rerun", "schema-diff", "repset-diff", "spock-diff",
                 "mtree table-diff", "blockmap table-diff")


def is_diff_command(args):
    """Tell whether the ACE arguments args run a diff command."""
    return " ".join(args[:1]) in DIFF_COMMANDS or " ".join(args[:2]) in DIFF_COMMANDS


def status_matches_exit(status, code):
    """Tell whether the exit code matches the status of a run summary."""
    if status == "error":
        return all(code not in codes for codes in STATUS_CODES.values())
    return code in STATUS_CODES.get(status, ())


def read_summary(workdir):
    """Return the run summary in workdir, None when there is none, or a
    string that says why it cannot be read. The work directory is cleaned
    at start and after each command, so a summary there belongs to the last
    command."""
    files = [f for f in os.listdir(workdir) if f.endswith(SUMMARY_SUFFIX)]
    if not files:
        return None
    if len(files) > 1:
        return "the command wrote %d run summaries" % len(files)
    try:
        with open(os.path.join(workdir, files[0])) as f:
            return json.load(f)
    except (OSError, ValueError) as e:
        return "cannot read the run summary %s: %s" % (files[0], e)


def refusal_outcome(detail):
    """Name the refusal that the error detail gives, or "error"."""
    if "has no partitions that store rows" in detail:
        return "no-partitions"
    if "no primary key found" in detail:
        return "no-pk"
    if re.search(r"the primary key of .* has the generated column", detail):
        return "generated-key"
    if re.search(r"table '.*' has no columns on", detail):
        return "no-columns"
    if re.search(r"table '.*' not found on", detail):
        return "missing"
    if SCHEMA_MISMATCH_RE.search(detail):
        return "schema-mismatch"
    return "error"


def run_ace(ace, workdir, args, timeout):
    """Run one ACE command; return (outcome, differences, detail, output,
    summary). summary is the run summary of a diff command, or None."""
    start = time.monotonic()
    # ACE reads ACE_CONFIG, ACE_PGSERVICEFILE and PGSERVICEFILE before the
    # files in the work directory; set the ACE ones so that no other
    # configuration or cluster is used.
    workdir = os.path.abspath(workdir)
    env = dict(os.environ,
               ACE_CONFIG=os.path.join(workdir, "ace.yaml"),
               ACE_PGSERVICEFILE=os.path.join(workdir, "pg_service.conf"))
    try:
        # A fixed argument list and no shell, as in Node.psql.
        p = subprocess.run([ace] + args, cwd=workdir, env=env, timeout=timeout,  # nosec B603 # nosemgrep
                           stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    except subprocess.TimeoutExpired as e:
        out = (e.output or b"").decode(errors="replace")
        return "hang", None, "no result after %d s" % timeout, out, None
    out = p.stdout.decode(errors="replace")
    took = "%.1fs" % (time.monotonic() - start)
    if p.returncode < 0:
        # Ended by a signal: whatever it printed is not a result.
        return "killed", None, "ended by signal %d" % -p.returncode, out, None
    if p.returncode != 0 and PANIC_RE.search(out):
        return "panic", None, "", out, None
    if not is_diff_command(args):
        errors = ERROR_RE.findall(out)
        if p.returncode == 0 and not errors:
            return "ok", None, took, out, None
        lines = out.strip().splitlines()
        detail = errors[-1].strip() if errors else (lines[-1] if lines else "exit %d" % p.returncode)
        return refusal_outcome(detail), None, detail, out, None

    summary = read_summary(workdir)
    if not isinstance(summary, dict):
        return "error", None, summary or "exit %d and no run summary" % p.returncode, out, None
    if summary.get("exit_code") != p.returncode:
        return "error", None, "exit %d, but the run summary has exit code %s" % (
            p.returncode, summary.get("exit_code")), out, summary
    status = summary.get("status")
    if not status_matches_exit(status, p.returncode):
        return "error", None, "exit %d does not go with the status %r of the run summary" % (
            p.returncode, status), out, summary
    if status == "identical":
        return "match", 0, took, out, summary
    if status == "differences":
        return "diff", summary.get("rows_different"), took, out, summary
    failures = summary.get("failures") or []
    detail = failures[0].get("message", "") if failures else "exit %d" % p.returncode
    if status == "partial":
        return "partial", None, detail, out, summary
    return refusal_outcome(detail), None, detail, out, summary


def classify_schema_verdict(outcome, out, summary):
    """Turn the result of schema-diff --ddl-only or --compare=structure into
    identical/diff/error."""
    if outcome in HARD:
        return outcome
    return {"match": "identical", "diff": "diff"}.get(outcome, "error")


# The counts of a schema-diff data run, and the reference outcome that each
# table of the schema must give.
SCHEMA_DATA_COUNTS = ("match", "diff", "missing", "error")
SCHEMA_DATA_CLASS = {"no-pk": "error", "no-columns": "error", "generated-key": "error",
                     "schema-mismatch": "error"}
# The field of the counts in the run summary for each count.
SCHEMA_DATA_FIELD = {"match": "identical", "diff": "different", "missing": "missing", "error": "failed"}


def classify_schema_data(outcome, out, summary):
    """Turn the run summary of a schema-diff data run into "match=N diff=N ...".

    A run that compared the tables ends with match, diff or partial; a
    table that could not be compared is counted. Any other end, for example
    a stop of the run, fails the check even when the counts are right."""
    if outcome in HARD:
        return outcome
    if outcome not in ("match", "diff", "partial") or not summary:
        return "error"
    counts = summary.get("counts") or {}
    return " ".join("%s=%d" % (k, counts.get(SCHEMA_DATA_FIELD[k], 0)) for k in SCHEMA_DATA_COUNTS)


def tree_counts(names, refs):
    """Return the counts that a comparison of the tables names must give."""
    want = collections.Counter(SCHEMA_DATA_CLASS.get(refs[n].outcome, refs[n].outcome) for n in names)
    return " ".join("%s=%d" % (k, want[k]) for k in SCHEMA_DATA_COUNTS)


def classify_tree(outcome, out, summary):
    """Turn the run summary of table-diff of a tree into "match=N diff=N ...".

    When every table of the tree failed, the run has no verdict and must end
    with an error that names a refusal. Any other run must have a verdict."""
    counts = (summary or {}).get("counts") or {}
    if counts.get("failed") and not counts.get("compared") and not counts.get("missing"):
        outcome = "partial" if outcome in REFUSALS + ("schema-mismatch",) else "error"
    return classify_schema_data(outcome, out, summary)


def classify_mtree_build(outcome, out, summary):
    """Tell the refusals of mtree build that are by design from errors."""
    if outcome in HARD + ("ok",):
        return outcome
    if re.search(r"is a partitioned table|has child tables through inheritance", out):
        return "unsupported"
    if re.search(r"has 0 rows on all nodes|has no rows on the reference node", out):
        return "empty"
    return "error"


# The refusals of blockmap build: each one names what is wrong with the
# table. The test does not predict them: a table that build refuses is not
# compared, but a failure of build with any other message is an error.
BMAP_REFUSAL_RE = re.compile(
    r"is a partitioned table|has child tables through inheritance|is not a plain table"
    r"|is of an enum, composite, range or array type"
    r"|is ordered in another way on node"
    r"|the columns or the primary key of .* differ between nodes"
    r"|the types or collations of the key of .* differ between nodes"
    r"|blockmap needs REPLICA IDENTITY DEFAULT")


def classify_bmap_build(outcome, out, summary):
    """Tell the refusals of blockmap build from errors."""
    if outcome in HARD + ("ok",):
        return outcome
    return "refused" if BMAP_REFUSAL_RE.search(out) else "error"


# What blockmap table-diff prints when it compares the block lists.
BMAP_NARROW = "blockmap: comparing only the rows of the blocks that differ"
BMAP_EQUAL_RE = re.compile(r"blockmap: all blocks of .* are equal on all nodes")


def classify_bmap_diff(outcome, diffs, out):
    """Check that blockmap table-diff used the block lists.

    With equal block lists the command compares no rows, and its result is a
    match. A comparison of the whole table says nothing about the block
    lists, so it is the outcome "whole-table". Return (outcome, differences,
    detail or None).
    """
    if outcome == "match" and BMAP_EQUAL_RE.search(out):
        return "match", 0, None
    if outcome in ("ok", "match", "diff") and BMAP_NARROW not in out:
        return "whole-table", None, "the block lists were not used"
    return outcome, diffs, None


def load_known(path, cell):
    """Read known.tsv: cell, command, object, connections, result, reason.

    "*" in the cell column matches every case; the object and connections
    columns take exact values only. The result is written as in
    results.tsv, with the number of differences where there is one (for
    example diff:3). Two lines with the same command, object and
    connections for this case are an error. An empty path means no file;
    a path that does not exist is an error.
    """
    known = {}
    if not path:
        return known
    if not os.path.isfile(path):
        sys.exit("known results file %s does not exist" % path)
    with open(path) as f:
        for n, line in enumerate(f, 1):
            line = line.rstrip("\n")
            if not line.strip() or line.lstrip().startswith("#"):
                continue
            parts = line.split("\t")
            if len(parts) < 5:
                sys.exit("%s:%d: expected at least 5 tab-separated fields" % (path, n))
            c, command, obj, conns, outcome = parts[:5]
            if outcome in HARD:
                sys.exit("%s:%d: a %s cannot be a known result" % (path, n, outcome))
            if not any(command in names for names in RESULT_COMMANDS.values()):
                sys.exit("%s:%d: unknown command %r" % (path, n, command))
            if "*" in (obj, conns):
                sys.exit("%s:%d: \"*\" is allowed only in the case column" % (path, n))
            if c in ("*", cell):
                key = (command, obj, conns)
                if key in known:
                    sys.exit("%s:%d: same selector as line %d" % (path, n, known[key][2]))
                known[key] = (outcome, parts[5] if len(parts) > 5 else "", n)
    return known


class Runner:
    def __init__(self, args):
        self.ace = os.path.abspath(args.ace)
        self.workdir = os.path.abspath(args.workdir)
        self.acedir = os.path.join(self.workdir, "ace")
        self.logdir = os.path.join(self.workdir, "logs")
        self.timeout = args.timeout
        self.known = load_known(args.known, args.cell)
        self.used_known = set()
        self.results = []
        self.failures = []
        os.makedirs(self.logdir, exist_ok=True)
        os.makedirs(self.acedir, exist_ok=True)
        with open(os.path.join(self.acedir, "pg_service.conf"), "w") as f:
            f.write("[%s]\ndbname=regression\nuser=postgres\n\n" % CLUSTER)
            for name, port in zip(NODES, (args.port1, args.port2)):
                f.write("[%s.%s]\nhost=127.0.0.1\nport=%d\n\n" % (CLUSTER, name, port))
        config = os.path.join(self.acedir, "ace.yaml")
        if not os.path.exists(config):
            # The output goes to a log, so that the reason of a failure can
            # be read. A failure stops the run. The file is written under a
            # temporary name and gets its real name only when the command
            # succeeds, so a later run never reads a partly written file.
            log = os.path.join(self.logdir, "config-init.log")
            tmp = config + ".tmp"
            if os.path.exists(tmp):
                os.remove(tmp)
            with open(log, "w") as f:
                try:
                    res = subprocess.run([self.ace, "config", "init", "--path", tmp],  # nosec B603 # nosemgrep
                                         cwd=self.acedir, stdout=f, stderr=subprocess.STDOUT,
                                         timeout=self.timeout)
                except subprocess.TimeoutExpired:
                    sys.exit("ace config init did not finish in %d s, see %s" % (self.timeout, log))
            if res.returncode != 0 or not os.path.isfile(tmp):
                sys.exit("ace config init failed with exit status %d, see %s" % (res.returncode, log))
            os.replace(tmp, config)
        # A run that was stopped can leave the files of its last command,
        # such as a run summary, in a work directory that is used again.
        # Remove them, so that the first command finds only its own files.
        self.clean()

    def clean(self):
        """Remove what a command left in the work directory, except the config."""
        for entry in os.listdir(self.acedir):
            if entry in ("pg_service.conf", "ace.yaml", "ace_tasks.db"):
                continue
            path = os.path.join(self.acedir, entry)
            if os.path.isdir(path):
                shutil.rmtree(path, ignore_errors=True)
            else:
                os.remove(path)

    def run(self, cmd, obj, conns, args, expected, exp_diffs=None, note="", classify=None,
            also=(), adjust=None):
        """Run one ACE command, compare the result with the expected one, and
        record it. Return the outcome.

        classify turns the outcome, the output and the run summary into an
        outcome without a number of differences. adjust can change the
        outcome, the number of differences and the detail of a command with a
        verdict of rows; it gets no outcome that always fails."""
        outcome, diffs, detail, out, summary = run_ace(self.ace, self.acedir, args, self.timeout)
        self.clean()
        if classify:
            outcome, diffs = classify(outcome, out, summary), None
        if adjust and outcome not in HARD:
            outcome, diffs, why = adjust(outcome, diffs, out)
            detail = why or detail
        ok = check(expected, exp_diffs, outcome, diffs, also)
        status = "ok" if ok else "FAIL"
        exp = expected if exp_diffs is None else "%s:%d" % (expected, exp_diffs)
        got = outcome if diffs is None else "%s:%d" % (outcome, diffs)
        # A line applies when its selector is this run and its result is
        # the whole result, with its count of differences. A panic, a
        # timeout or a kill is never accepted as known.
        k = self.known.get((cmd, obj, str(conns)))
        if not ok and k and k[0] == got and outcome not in HARD:
            self.used_known.add(k[2])
            status = "known"
            detail = "%s: %s" % (k[1], detail) if k[1] else detail
        elif ok and k and expected != "clean":
            status = "STALE"
            detail = "known.tsv:%d lists %s, but the result is as expected now" % (k[2], k[0])
        row = (cmd, obj, str(conns), exp, got, status, note or detail)
        self.results.append(row)
        if status in ("FAIL", "STALE"):
            self.failures.append(row)
            # Two names can give the same text here, so the number of the
            # failure keeps each log apart.
            logname = re.sub(r"[^A-Za-z0-9_.-]", "_", "%s-%s-%s-%d.log" % (
                cmd, obj, conns, len(self.failures)))
            with open(os.path.join(self.logdir, logname), "w") as f:
                f.write("ace " + " ".join(args) + "\n\n" + out)
        if status != "ok":
            print("%-6s %-13s %-42s conns=%-2s expected=%-10s got=%-10s %s" % (
                status, cmd, obj, conns, exp, got, note or detail), flush=True)
        return outcome

    def fail(self, cmd, obj, detail):
        """Record a failure of the test itself, not of an ACE command."""
        row = (cmd, obj, "0", "-", "-", "FAIL", detail)
        self.results.append(row)
        self.failures.append(row)
        print("%-6s %-13s %-42s %s" % ("FAIL", cmd, obj, detail), flush=True)

    def report(self, full):
        """Write results.tsv, print the summary, and return True if the run
        passed. full is False when an option limits the run (see main())."""
        with open(os.path.join(self.workdir, "results.tsv"), "w") as f:
            f.write("command\tobject\tconnections\texpected\tresult\tstatus\tdetail\n")
            # A name can hold a tab or a line break; escape them as COPY
            # does, so that each row keeps its fields.
            for row in self.results:
                f.write("\t".join(tsv_field(v) for v in row) + "\n")
        print()
        for cmd in sorted(set(r[0] for r in self.results)):
            rows = [r for r in self.results if r[0] == cmd]
            status = collections.Counter(r[5] for r in rows)
            outcome = collections.Counter(r[4].split(":")[0] for r in rows)
            print("%-13s %4d runs: %s; results: %s" % (
                cmd, len(rows),
                ", ".join("%s %d" % kv for kv in sorted(status.items())),
                ", ".join("%s %d" % kv for kv in sorted(outcome.items()))))
        # Only a full run covers every line of known.tsv, so only a full run
        # can tell that a line is not used any more.
        if not full:
            print("limited run: known.tsv is not checked for unused lines")
            return not self.failures
        unused = sorted(set(v[2] for v in self.known.values()) - self.used_known)
        for n in unused:
            print("STALE  known.tsv:%d matches nothing in this run" % n)
        return not self.failures and not unused


def tsv_field(value):
    return (value.replace("\\", "\\\\").replace("\t", "\\t")
            .replace("\n", "\\n").replace("\r", "\\r"))


def check(expected, exp_diffs, outcome, diffs, also=()):
    if outcome in HARD:
        return False
    if expected == "clean":
        return outcome in ("identical", "diff")
    if outcome in also:
        return True
    if outcome != expected:
        return False
    return exp_diffs is None or diffs == exp_diffs


def check_left(r, cmd, nodes, sql):
    """Record a failure for each node where sql finds objects that a
    teardown left. A query that does not end in time or fails is a failure
    of the test itself; it is recorded, and the run goes on, so the report
    still has the results of the commands before it."""
    for node in nodes:
        try:
            left = node.psql(sql)[1].decode(errors="replace").strip()
        except (PsqlTimeout, RuntimeError) as e:
            r.fail(cmd, CLUSTER, str(e))
            continue
        if left:
            r.fail(cmd, CLUSTER, "%s: left %s" % (node.name, left))


def main():
    ap = argparse.ArgumentParser(description="Run ACE on two regression databases.")
    ap.add_argument("--ace", required=True, help="ACE binary")
    ap.add_argument("--psql", required=True, help="psql binary for the reference queries")
    ap.add_argument("--port1", type=int, required=True)
    ap.add_argument("--port2", type=int, required=True)
    ap.add_argument("--workdir", required=True)
    ap.add_argument("--cell", required=True, help="name of this case in known.tsv")
    ap.add_argument("--known", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "known.tsv"))
    ap.add_argument("--conns", default="1,0,32",
                    help="values of --max-connections; 0 runs without the option")
    ap.add_argument("--block-size", type=int, default=50, help="table-diff block size")
    ap.add_argument("--timeout", type=int, default=120, help="seconds for one ACE command")
    ap.add_argument("--tables", default="", help="regular expression to select tables")
    ap.add_argument("--commands", default=",".join(COMMANDS))
    ap.add_argument("--no-changes", action="store_true",
                    help="do not delete rows on node n2 before the run")
    args = ap.parse_args()
    # Both nodes are on 127.0.0.1, so one port means one server compared
    # with itself.
    if args.port1 == args.port2:
        ap.error("--port1 and --port2 must differ")

    commands = args.commands.split(",")
    unknown = sorted(set(commands) - set(COMMANDS))
    if unknown:
        ap.error("unknown --commands: %s (choose from %s)" % (", ".join(unknown), ", ".join(COMMANDS)))

    r = Runner(args)
    nodes = (Node(NODES[0], args.port1, args.psql, args.timeout),
             Node(NODES[1], args.port2, args.psql, args.timeout))
    conns = [int(c) for c in args.conns.split(",")]
    # --tables, --commands and --conns exist to repeat a part of the run by
    # hand. Such a limited run checks every command it runs in the same way,
    # but only a full run can tell that a line of known.tsv is not used.
    full = (not args.tables and set(commands) == set(COMMANDS)
            and set(conns) >= set(int(c) for c in ap.get_default("conns").split(",")))
    majors = [int(n.psql("SHOW server_version_num;")[1]) // 10000 for n in nodes]

    t1, t2 = list_tables(nodes[0]), list_tables(nodes[1])
    names = sorted(n for n in set(t1) | set(t2) if re.search(args.tables, n))
    print("PostgreSQL %d and %d; tables: %d on %s, %d on %s, %d selected" % (
        majors[0], majors[1], len(t1), NODES[0], len(t2), NODES[1], len(names)), flush=True)
    if not names:
        sys.exit("no table matches --tables %r" % args.tables)
    # Every selected command must have something to compare; otherwise the
    # run would pass with an empty report.
    # schema-diff takes the schema name as it is in the catalog, not quoted.
    schemas = sorted(set(t1[n].schema for n in names if n in t1 and n in t2))
    if "schema-diff" in commands and not schemas:
        sys.exit("schema-diff: no selected table is on both nodes")
    # mtree builds a tree only for a table whose rows the reference compares:
    # on both nodes, with no refusal, the same primary key and the same
    # columns (see reference()).
    # blockmap builds a block list for the same tables.
    for group in ("mtree", "blockmap"):
        if group in commands and not any(
                not refusal(t1.get(n)) and not refusal(t2.get(n))
                and t1[n].key == t2[n].key and t1[n].columns == t2[n].columns for n in names):
            sys.exit("%s: no selected table with the same primary key and columns is on both nodes"
                     % group)
    # The rows are deleted in the same tables whatever --tables selects, so
    # that a run on some tables sees the same data as a full run.
    if not args.no_changes:
        changed, timed_out = make_differences(nodes[1], t1, t2)
        print("deleted one row on %s in %d tables" % (NODES[1], changed), flush=True)
        for name, detail in timed_out:
            r.fail("delete", name, detail)
        # Without a deleted row, no table differs because of this step, and
        # the code that reads the rows that differ may never run.
        if not changed:
            r.fail("delete", NODES[1], "no row was deleted; use --no-changes to run without deletes")

    # The tables of the tree of each selected table that store rows, on either
    # node. They need a reference too, also when --tables does not select them.
    stores = {n: sorted(set(m for t in (t1, t2) if n in t for m in t[n].stores)) for n in names}
    referenced = sorted(set(names).union(*stores.values()))
    with concurrent.futures.ThreadPoolExecutor(8) as pool:
        refs = dict(zip(referenced, pool.map(
            lambda n: reference(nodes, n, t1.get(n), t2.get(n)), referenced)))
    # A reference that could not be read fails the run whatever commands
    # are selected; the commands then skip the table or fail on it.
    for name in referenced:
        if refs[name].outcome == "reference-error":
            r.fail("reference", name, refs[name].note)

    if "table-diff" in commands:
        for name in names:
            ref = refs[name]
            for c in conns:
                cmd = ["table-diff", "-b", str(args.block_size)]
                cmd += ["-M", str(c)] if c else []
                if name not in t1 or name not in t2 or t1[name].stores == t2[name].stores == [name]:
                    r.run("table-diff", name, c, cmd + [CLUSTER, name],
                          ref.outcome, ref.diffs, ref.note, also=ref.also)
                elif not stores[name]:
                    r.run("table-diff", name, c, cmd + [CLUSTER, name], "no-partitions")
                else:
                    r.run("table-diff", name, c, cmd + [CLUSTER, name],
                          tree_counts(stores[name], refs), classify=classify_tree)

    if "mtree" in commands:
        # mtree table-diff needs one connection for the tree transaction
        # and at least one more, so 1 becomes 2.
        mconns = sorted(set(max(c, 2) if c else 0 for c in conns), key=lambda c: (c != 2, c))
        r.run("mtree-init", CLUSTER, 0, ["mtree", "init", CLUSTER], "ok")
        for name in names:
            ref = refs[name]
            if ref.outcome not in ("match", "diff", "partitioned"):
                continue
            # A partitioned table and a table with child tables get no tree; an
            # empty table gets none either. Blocks of 10 rows give real trees
            # on small tables.
            if stores[name] != [name]:
                expected = "unsupported"
            elif ref.rows == 0:
                expected = "empty"
            else:
                expected = "ok"
            # Each connection limit builds its own tree and compares with
            # it; the tree is removed before the next build. mtree build
            # needs at least 3 connections (a cutting worker, a hash worker
            # and the tree transaction), so the smallest case builds with 3
            # and compares with 2.
            for c in mconns:
                bc = max(c, 3) if c else 0
                build_limit = ["-M", str(bc)] if bc else []
                built = r.run("mtree-build", name, bc,
                              ["mtree", "build", "-b", "10", "-B"] + build_limit + [CLUSTER, name],
                              expected, classify=classify_mtree_build)
                if built != "ok":
                    continue
                limit = ["-M", str(c)] if c else []
                r.run("mtree-diff", name, c, ["mtree", "table-diff"] + limit + [CLUSTER, name],
                      ref.outcome, ref.diffs)
                r.run("mtree-drop", name, c, ["mtree", "teardown-table", CLUSTER, name], "ok")
        if r.run("mtree-teardown", CLUSTER, 0, ["mtree", "teardown", CLUSTER], "ok") == "ok":
            check_left(r, "mtree-teardown", nodes, TEARDOWN_LEFT_SQL)

    if "schema-diff" in commands:
        expected = "identical" if majors[0] == majors[1] else "clean"
        # The schema name is passed as it is and can start with "-", so "--"
        # ends the options before it.
        for s in schemas:
            r.run("schema-ddl", s, 0, ["schema-diff", "--ddl-only", "--", CLUSTER, s],
                  expected, classify=classify_schema_verdict)
            r.run("schema-struct", s, 0, ["schema-diff", "--compare=structure", "--", CLUSTER, s],
                  expected, classify=classify_schema_verdict)
        # The data mode runs table-diff on every table that stores the rows of
        # the tables of the schema, and counts how many tables match, differ,
        # are on one node only, or fail. Each count must agree with the
        # reference results.
        # schema-diff compares every table of the schema, whatever --tables
        # selects, so the counts can be checked only without --tables.
        # A public table on one node only counts as missing, so the run
        # needs no table that is on both nodes.
        if not args.tables and any((t1.get(n) or t2.get(n)).schema == "public" for n in names):
            # A partitioned table of the schema stands for its partitions,
            # which can be in another schema.
            expected = tree_counts(
                set(m for n in names if (t1.get(n) or t2.get(n)).schema == "public" for m in stores[n]), refs)
            for c in conns:
                limit = ["-M", str(c)] if c else []
                r.run("schema-data", "public", c, ["schema-diff"] + limit + [CLUSTER, "public"],
                      expected, classify=classify_schema_data)

    if "blockmap" in commands:
        run_blockmap(r, nodes, names, refs, conns, args.block_size)

    sys.exit(0 if r.report(full) else 1)


def run_blockmap(r, nodes, names, refs, conns, block_size):
    """Check blockmap build, blockmap table-diff and blockmap teardown."""
    # table-diff uses the block lists only with at least 2 connections per
    # node, so 1 becomes 2.
    bconns = sorted(set(max(c, 2) if c else 0 for c in conns), key=lambda c: (c != 2, c))
    # After a failed init no table is built, but teardown still runs: node n1
    # keeps its state for the second run.
    ready = r.run("bmap-init", CLUSTER, 0, ["blockmap", "init", CLUSTER], "ok") == "ok"
    for name in (names if ready else ()):
        ref = refs[name]
        if ref.outcome not in ("match", "diff", "partitioned"):
            continue
        built = r.run("bmap-build", name, 0,
                      ["blockmap", "build", "--block-size", str(BMAP_BLOCK_SIZE), CLUSTER, name],
                      "refused" if ref.outcome == "partitioned" else "ok", classify=classify_bmap_build,
                      also=("refused",))
        if built != "ok":
            continue
        for i, c in enumerate(bconns):
            # table-diff marks the blocks that differ dirty. In a table with
            # few blocks they are more than the share of dirty blocks that
            # table-diff accepts, so update hashes them again before the
            # next comparison.
            if i > 0 and ref.outcome == "diff":
                r.run("bmap-update", name, c, ["blockmap", "update", CLUSTER], "ok")
            limit = ["-M", str(c)] if c else []
            r.run("bmap-diff", name, c,
                  ["blockmap", "table-diff", "-b", str(block_size)] + limit + [CLUSTER, name],
                  ref.outcome, ref.diffs, ref.note, adjust=classify_bmap_diff)
        r.run("bmap-drop", name, 0, ["blockmap", "teardown-table", CLUSTER, name], "ok")
    if r.run("bmap-teardown", CLUSTER, 0, ["blockmap", "teardown", CLUSTER], "ok") == "ok":
        check_left(r, "bmap-teardown", nodes, BMAP_TEARDOWN_LEFT_SQL)


if __name__ == "__main__":
    main()
