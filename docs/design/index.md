# ACE Architecture and Design Documents

For information about feature design:

* For detailed information about ACE table-diff architecture, visit [here](table_diff.md).
* For detailed information about Merkle tree architecture, visit [here](merkle.md).

## Stored objects and upgrades

ACE does not upgrade the objects that it stores when it moves to a new major version: Merkle trees with their tree tables, key types and metadata, and diff results. After such an upgrade, every Merkle tree must be built again, and every diff must run again. `mtree teardown` drops every tree and the metadata table, so `mtree teardown` and `mtree init` once, then `mtree build` for each table, start from nothing.

So code does not read, convert or repair an object that an earlier major version stored. A new property of a stored object, such as a new index on a tree table or a new check at build time, applies only to objects that the new version builds. Code may rely on it for every object it uses, and it does not need a fallback for objects without it.

Code refuses an object of an earlier release, so that it never uses one by mistake. `table-repair` and `table-rerun` refuse a diff result by its format version. `mtree update` and `mtree table-diff` refuse a Merkle tree by its hash version and ask to build the tree again. `mtree update`, `mtree table-diff` and `mtree build` refuse a metadata table of an earlier release by its columns, before they change anything, and ask for `mtree teardown` and `mtree init`. A release that changes stored trees gets a hash version that no earlier release had. The version is raised once for a release, not for each change: if main already has a version that no release had, a new change does not raise it again.

This rule applies to every major version after v3.0.0. The upgrade from 2.1.x to v3.0.0 is the last one that converted Merkle trees in place (see v3.0.0 in the [changelog](../CHANGELOG.md)).

## Data types

A column or a primary key can have a type that a user or an extension created. ACE expects such a type to follow the usual rules of PostgreSQL types:

1. The input function of the type reads the text of its output function back into the same value: the value is equal to the original one, and its output is the same text.
2. If the type has a cast to `text`, the cast gives the same text as the output function.
3. If the type has a cast from `text`, the cast gives the same value as the input function.

ACE does not check these rules. For a type that breaks them, a diff can report equal rows as different or miss rows that differ, and a repair can fail or write a wrong value (for a cast from `text`, see [merkle.md](merkle.md)). Code does not need special cases for such types. Built-in types are different: ACE handles their known exceptions, for example `bpchar`, whose cast to `text` removes trailing spaces (see the rule of equality in [table_diff.md](table_diff.md#rule-of-equality)).
