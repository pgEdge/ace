#!/usr/bin/env python3
#
# Make two dumps of a database comparable line by line.
#
#   dump-lines.py toc   read the list of a dump (pg_restore -l) and print it
#                       sorted by the description of each entry
#   dump-lines.py       read a plain text dump that pg_restore made with the
#                       sorted list (-L) and print it in a normal form
#
# Before PostgreSQL 18, pg_dump orders some objects with the same name by
# OID, so the objects of a restored database can come in another order.
# The sorted list gives both dumps the same order of entries; the dump
# identifier and the OIDs of an entry are not part of its sort key. Inside
# an entry, the order of the lines is kept, so a change inside an object
# (the order of enum labels, of the columns of a table, the text of a
# function) is a difference. Entries with the same description (two
# operators with the same name, for example) are sorted by their text.
#
# Two differences are allowed. pg_dump does not keep the column order of a
# table that inherits columns from a parent table: the restored table gets
# the inherited columns first. Only for such a table (CREATE TABLE with
# INHERITS), the column lines of CREATE TABLE are sorted without the comma
# at the end, and the columns of COPY and the values of its rows are put in
# the order of the column names. And the rows of a table have no order, so
# the rows of each COPY command are sorted.
#
# The \restrict and \unrestrict lines hold a random key that is new in each
# dump, so they are left out.

import itertools
import re
import sys

TOC_KEY_RE = re.compile(r"^\d+; \d+ \d+ ")
HEADER_RE = re.compile(r"^-- (Data for )?Name: ")
RESTRICT_RE = re.compile(r"^\\(un)?restrict ")
CREATE_TABLE_RE = re.compile(r"^CREATE (?:UNLOGGED |FOREIGN )?TABLE (.+) \($")


def sort_toc(text):
    """Return the entries of a dump list sorted by their description: the
    text after the dump identifier and the two OIDs. Comment lines are
    left out."""
    entries = [s for s in text.split("\n") if TOC_KEY_RE.match(s)]
    return sorted(entries, key=lambda s: TOC_KEY_RE.sub("", s, count=1))


def split_names(text):
    """Split a list of identifiers at the commas outside double quotes."""
    names, cur, quoted = [], [], False
    for ch in text:
        if ch == '"':
            quoted = not quoted
        if ch == "," and not quoted:
            names.append("".join(cur).strip())
            cur = []
        else:
            cur.append(ch)
    names.append("".join(cur).strip())
    return names


def copy_columns(line):
    """Return (table, column names) of a COPY ... FROM stdin; line, or None."""
    if not (line.startswith("COPY ") and line.endswith(") FROM stdin;")):
        return None
    quoted = False
    for i, ch in enumerate(line):
        if ch == '"':
            quoted = not quoted
        elif ch == "(" and not quoted:
            return line[len("COPY "):i].strip(), split_names(line[i + 1:-len(") FROM stdin;")])
    return None


def statement_end(lines, i):
    """Return the index of the line that ends the command started at line i."""
    while i < len(lines) - 1 and not lines[i].endswith(";"):
        i += 1
    return i


def inherited_tables(lines):
    """Return the names of the tables whose CREATE TABLE has INHERITS."""
    names = set()
    for i, line in enumerate(lines):
        m = CREATE_TABLE_RE.match(line)
        if m and any(s.startswith("INHERITS (") for s in lines[i:statement_end(lines, i) + 1]):
            names.add(m.group(1))
    return names


def create_table(stmt):
    """Return the lines of a CREATE TABLE command with INHERITS, with the
    column lines (between the first line and the line that starts with
    ")") sorted and without the comma at the end."""
    end = next((k for k, s in enumerate(stmt) if s.startswith(")")), len(stmt))
    return [stmt[0]] + sorted(s.rstrip(",") for s in stmt[1:end]) + stmt[end:]


def copy_data(lines, i, cols, inherited):
    """Return (lines, index after the line \\.) for a COPY command whose
    rows start at lines[i]: the COPY line, the sorted rows and \\."""
    table, names = cols
    order = list(range(len(names)))
    if inherited:
        order.sort(key=lambda k: names[k])
    rows = []
    while i < len(lines) and lines[i] != "\\.":
        # COPY escapes a tab inside a value, so a tab always separates
        # two values.
        values = lines[i].split("\t")
        if len(values) == len(order):
            values = [values[k] for k in order]
        rows.append("\t".join(values))
        i += 1
    head = "COPY %s (%s) FROM stdin;" % (table, ", ".join(names[k] for k in order))
    return [head] + sorted(rows) + ["\\."], i + 1


def normalize(lines):
    """Return the lines of a plain dump with the allowed differences taken
    out (see the top of the file); the order of the lines is kept."""
    inherited = inherited_tables(lines)
    out = []
    i = 0
    while i < len(lines):
        line = lines[i]
        i += 1
        if RESTRICT_RE.match(line):
            continue
        m = CREATE_TABLE_RE.match(line)
        if m and m.group(1) in inherited:
            end = statement_end(lines, i - 1)
            out.extend(create_table(lines[i - 1:end + 1]))
            i = end + 1
            continue
        cols = copy_columns(line)
        if cols:
            rows, i = copy_data(lines, i, cols, cols[0] in inherited)
            out.extend(rows)
        else:
            out.append(line)
    return out


def entry_header(block):
    """Return the header line of an entry, or None for the text before the
    first entry."""
    return block[1] if len(block) > 1 and HEADER_RE.match(block[1]) else None


def split_entries(lines):
    """Return the entries of a plain dump as lists of lines, with the text
    before the first entry first. An entry starts at the line -- before its
    header."""
    starts = [k for k in range(len(lines) - 1) if lines[k] == "--" and HEADER_RE.match(lines[k + 1])]
    bounds = [0] + starts + [len(lines)]
    return [lines[a:b] for a, b in zip(bounds, bounds[1:]) if a < b]


def sort_same_entries(lines):
    """Sort by their text the neighbour entries that have the same header
    line."""
    out = []
    for header, group in itertools.groupby(split_entries(lines), key=entry_header):
        group = list(group)
        for block in sorted(group) if header else group:
            out.extend(block)
    return out


def main():
    data = sys.stdin.buffer.read().decode("utf-8", errors="surrogateescape")
    if sys.argv[1:] == ["toc"]:
        out = sort_toc(data)
    else:
        out = sort_same_entries(normalize(data.split("\n")))
    sys.stdout.buffer.write("\n".join(out).encode("utf-8", errors="surrogateescape") + b"\n")


if __name__ == "__main__":
    main()
