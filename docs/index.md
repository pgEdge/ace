# ACE Getting Started

ACE is a powerful tool designed to ensure and maintain consistency across nodes in a pgEdge Distributed Postgres cluster. ACE helps identify and resolve data inconsistencies, schema differences, and replication configuration mismatches across nodes.

Key features of ACE include:

- Table-level data comparison and repair
- Replication set level verification
- Diff-driven repair workflows
- Schema comparison
- Spock configuration validation

## ACE Use Cases

In an eventually consistent multi-master system, nodes may potentially diverge due to replication issues, network partitions, or node failures. ACE helps restore correctness by performing efficient, controlled comparisons and targeted repairs across nodes.


### Node Failures (Planned/Unplanned)
- **Problem:** A node rejoins the cluster but is out-of-sync.
- **Approach:** `table-diff` (or `repset-diff` / `schema-diff`) to assess drift; `table-repair` with `--dry-run` then apply.

### Network Partitions / Link Degradation
- **Problem:** Cross-region clusters experience Spock exceptions and partial replication.
- **Approach:** Identify impacted rows precisely with `table-diff`; repair with `--upsert-only` or `--insert-only` where appropriate to minimize risk.

### Planned Maintenance Windows
- **Problem:** Nodes fall behind during upgrades or maintenance.
- **Approach:** Run diffs and perform bulk `table-repair` to re-synchronize.

### Post-Repair Verification
- **Problem:** Need to confirm remediation success.
- **Approach:** Use `table-rerun --diff-file=<original-diff>` to verify that discrepancies no longer exist.

### Spock Configuration Validation
- **Problem:** Metadata/config drift can cause replication anomalies.
- **Approach:** Use `spock-diff` to compare Spock state across nodes; correct differences before they cause data drift.

### Large-Scale Integrity Checks
- **Problem:** Very large tables make full scans impractical.
- **Approach:** Use [Merkle trees](commands/mtree/index.md):
  - Initialize (`mtree init`) and build the tree (`mtree build`) once for each table, then use `mtree table-diff` for faster comparisons.
  - Optionally keep trees current with `mtree listen` for real-time tree updates. `mtree table-diff` then compares the trees that it keeps and exits with code `3` (incomplete); stop `mtree listen` for a diff that is current to the present moment.

## Simplifying ACE Operations

- **Schedule** ACE via CLI timers or the built-in scheduler to perform periodic checks (see [Scheduling ACE Runs](scheduling.md)).
- **Segment and Target** by schema, repset, or by using `table-filter` to keep runs predictable. 
- **Store** ACE-generated JSON/HTML reports for complete audit trails.

## Known Limitations

* ACE needs PostgreSQL 15 or later on every node of the cluster (see [Requirements](install.md#requirements)).
* ACE cannot be used on a table without a primary key, because primary keys are the basis for range partitioning, hash calculations, and other critical functions in ACE.
* ACE does not match catalog objects between nodes. A value of type `oid` or of a reg* type (`regclass`, `regtype`, `regproc`, `regnamespace` and the others) refers to an object of one node. ACE compares and repairs such a value as the text that the server prints, like any other value: an `oid` as a number, which differs between nodes for the same object, and a reg* value as the name of the object. The server prints this name without the schema when the object is visible in the `search_path` of the session, and the node that gets the value reads the name with its own `search_path`. So the same text can name different objects on two nodes. ACE does not check this; keep the schemas of the nodes equal (see schema-diff).
