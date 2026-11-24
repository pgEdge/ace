# Merkle Tree Architecture

Developing Merkle Trees for ACE is driven by the following requirements:

- Table-diff is efficient for one-off or infrequent checks, but rerunning it regularly recomputes block hashes across the entire table every time.
- When most data is unchanged, re-hashing every block is wasteful—especially on very large tables (think ~1 TB or ~1B rows) where hash scans dominate runtime and resource use.
- A Merkle tree lets us cache and reuse block hashes between runs. Unchanged subtrees are skipped; only branches covering modified rows are rehashed and compared, reducing I/O, CPU, and network load for recurring diffs.
- The goal is fast, incremental validation for operators who need frequent consistency checks without paying the full-block hashing cost each run.

## What Is a Merkle Tree?

- A Merkle tree is a hash tree: leaves hold hashes of data blocks; every internal node combines its children’s hashes into a parent hash. The root represents the entire dataset—if any leaf changes, all ancestors (and the root) change.
- ACE optimisation: parent nodes are computed as XORs of child hashes rather than hashing the concatenation. XOR is fast, associative, and easy to update incrementally when a child changes, making rebuilds cheaper for large trees.

```mermaid
flowchart TB
  ROOT["Root = (h1 XOR h2) XOR (h3 XOR h4)"]:::root

  N12["Parent = h1 XOR h2"]:::node
  N34["Parent = h3 XOR h4"]:::node

  L1["Leaf 1<br/>hash = h1"]:::leaf
  L2["Leaf 2<br/>hash = h2"]:::leaf
  L3["Leaf 3<br/>hash = h3"]:::leaf
  L4["Leaf 4<br/>hash = h4"]:::leaf

  ROOT --> N12
  ROOT --> N34
  N12 --> L1
  N12 --> L2
  N34 --> L3
  N34 --> L4

  classDef leaf fill:#eef2f7,stroke:#5b6f82,color:#0f1c2d;
  classDef node fill:#e8f0ff,stroke:#3b73b9,color:#0f1c2d;
  classDef root fill:#fff6e0,stroke:#d39b00,color:#1f2a44;
```

## How Merkle Trees Work in ACE

- **Initial build (full scan once)**: ACE partitions the table into PK-ordered blocks (like table-diff) and computes leaf hashes for every block on each node—this is the only full-table scan. The first block has no lower bound and the last block has no upper bound (see "Additional Split/Merge Considerations"). Parent hashes are built upward using XOR to form the root.
- **Block boundaries at build time**: `mtree build` cuts leaves with the same code as table-diff (`internal/consistency/slicer`, see the table-diff design document), on the reference node (the node with the highest estimated row count). No leaf holds more than `block_size` rows there when the tree is built. Leaves are hashed on all nodes at the same time, as soon as they are cut; then each node stores its leaves and builds its parents in its own transaction. ACE adds the table to the publication on every node before it hashes any leaf, so a concurrent change is in a leaf hash, in the CDC stream, or in both.
  - The first leaf stores the first key of the reference node as its `range_start`, but it has no lower bound, so rows that sort before it on another node are in that leaf. The cut hashes it with its start key, so ACE hashes it again without a lower bound once the cut is done. The last leaf has no upper bound; on an append-only table new rows go there and `update` splits it.
- **Change capture (pgoutput + replication slot)**: The table is added to a publication; pgoutput changes are streamed into a logical replication slot. ACE marks affected blocks as dirty based on PK ranges (no full re-scan).
- **Update step**: `UpdateMtree` reads accumulated changes from the slot, splits or merges blocks if needed, recomputes hashes only for dirty/new leaves, rebuilds parent XORs, and clears dirty flags. Block size is recovered from metadata to stay consistent with the build.
- **Diff step**: `DiffMtree` first runs an update (to fold recent changes into the tree), then traverses trees across nodes. Matching hashes at a node mean “skip subtree”; mismatches recurse until leaves are reached, where row-level diffs are fetched if required. When every mismatched block for a node pair compares clean at row level, the diff refreshes those stale leaf hashes from live data (a write to the `ace_mtree_*` tables) so the phantom mismatch does not recur.

```mermaid
flowchart TD
  Build["Build: full table scan<br/>compute leaf hashes<br/>build XOR parents"]:::build --> Slot["Logical replication slot<br/>(pgoutput changes)"]:::cdc
  Slot --> Update["Update: mark dirty blocks<br/>split/merge if needed<br/>rehash dirty leaves<br/>rebuild parents"]:::update
  Update --> Diff["Diff: compare roots<br>→ if mismatch, recurse<br>→ fetch rows at leaves"]:::diff

  classDef build fill:#eef2f7,stroke:#5b6f82,color:#0f1c2d;
  classDef cdc fill:#e8f0ff,stroke:#3b73b9,color:#0f1c2d;
  classDef update fill:#fff6e0,stroke:#d39b00,color:#1f2a44;
  classDef diff fill:#fdeaea,stroke:#d14343,color:#1f1a1a;
```

## CDC Pipeline and Dirty Block Detection

- **Capture**: Each node adds the table to a publication; pgoutput changes are streamed via a logical replication slot (see `UpdateFromCDC`). Inserts/deletes/updates are mapped to PK ranges; affected blocks are marked dirty—no rehash yet.
- **Persist**: The slot retains WAL until ACE consumes it; long delays can bloat WAL. Ensure slot retention is acceptable and the service role has replication/publication privileges.
- **Apply**: On `UpdateMtree`, ACE reads the slot, updates per-block counters/dirty flags, and resets `range_end` to NULL for the tail when new rows arrive past the last bound. Splits/merges are then decided from those dirty flags.
- **Options**: `--no-cdc` skips slot consumption (not recommended before a diff); `CDCProcessingTimeout` bounds how long ACE waits while applying changes.
- **User reminders**
  - Keep the slot healthy: monitor lag to avoid WAL buildup; drop/recreate only if you rebuild trees.
  - Run `update` before `diff` (ACE does this automatically for `diff`) so trees include recent changes.
  - Ensure the publication still includes the table and that the slot isn’t removed by maintenance.

```mermaid
flowchart LR
  WAL["WAL (pgoutput)"]:::wal --> Slot["Logical slot<br/>(retains changes)"]:::cdc --> Apply["UpdateFromCDC:<br/>mark dirty blocks<br/>update tail bound"]:::apply --> Update["UpdateMtree:<br/>split/merge decisions<br/>rehash dirty leaves"]:::update

  classDef wal fill:#eef2f7,stroke:#5b6f82,color:#0f1c2d;
  classDef cdc fill:#e8f0ff,stroke:#3b73b9,color:#0f1c2d;
  classDef apply fill:#fff6e0,stroke:#d39b00,color:#1f2a44;
  classDef update fill:#fdeaea,stroke:#d14343,color:#1f1a1a;
```

## Updates: Why Splits and Merges Matter

- **Why split?** Hot ranges can grow far beyond the intended block size due to concentrated inserts (e.g., sequential PKs). Oversized blocks slow hashing and make diff localisation coarse. Splitting restores a balanced fan-out and keeps leaf work bounded.
- **Why merge?** Sparse/deleted ranges can shrink, leaving tiny blocks that add overhead with little data. Merging adjacent small blocks reduces hash tasks and tree depth.
- **Update flow:** During `UpdateMtree`, ACE identifies dirty/new blocks from CDC, then:
  1. Finds overfull blocks and splits them (with re-sequencing of node positions).
  2. Optionally merges underfull blocks if `Rebalance` is enabled.
  3. Rehashes only the affected leaves and rebuilds parents.
  4. Clears dirty flags so future updates skip unchanged blocks.

```mermaid
flowchart LR
  CDC["CDC marks dirty blocks"]:::cdc --> SplitCheck{"Over block_size?"}:::split
  SplitCheck -->|yes| Split["Split block<br/>adjust ranges"]:::op
  SplitCheck -->|no| MergeCheck{"Under merge threshold?"}:::split
  MergeCheck -->|yes| Merge["Merge adjacent small blocks"]:::op
  MergeCheck -->|no| Skip["No shape change"]:::op

  Split --> Rehash["Rehash affected leaves"]:::rehash
  Merge --> Rehash
  Skip --> Rehash
  Rehash --> Parents["Rebuild parent XORs<br/>clear dirty flags"]:::rehash

  classDef cdc fill:#e8f0ff,stroke:#3b73b9,color:#0f1c2d;
  classDef split fill:#fff6e0,stroke:#d39b00,color:#1f2a44;
  classDef op fill:#eef2f7,stroke:#5b6f82,color:#0f1c2d;
  classDef rehash fill:#fdeaea,stroke:#d14343,color:#1f1a1a;
```

## Examples: Splitting and Merging Merkle Tree Nodes

- **Splitting**  
  - A split block is appended at the end (new `node_position = max + 1`) to avoid immediate parent-hash churn; afterward ACE re-sequences leaves by PK start so positions are contiguous for later maintenance.
  - Parent nodes are dropped and rebuilt after splits so XOR hashes reflect the new leaf layout.
  - Rationale: inserting the new block adjacent to the original would change hashes for every ancestor along that branch, forcing deeper traversal even though only two leaves changed. Appending preserves most parent-child hashes until the controlled rebuild, which limits needless tree churn.

- **Why adjacency hurts**  
  Inserting the split block next to the original forces a cascade of parent hash changes, so diff traversal cannot prune early.

```mermaid
flowchart TB
  TitleBad["Bad: insert adjacent (parent churn)"]:::title
    AROOT["p6' (root changed)"]:::root
    AP4["p4'"]:::node
    AP5["p5'"]:::node
    AP1["p1'"]:::node
    AP2["p2'"]:::node
    AP3["p3'"]:::node
    AX1["x1"]:::leaf
    AM["m (new)"]:::leaf
    AN["n (new)"]:::leaf
    AX3["x3"]:::leaf
    AX4["x4"]:::leaf
    AX5["x5"]:::leaf

    AROOT --> AP4
    AROOT --> AP5
    AP4 --> AP1
    AP4 --> AP2
    AP5 --> AP3
    AP1 --> AX1
    AP1 --> AM
    AP2 --> AN
    AP2 --> AX3
    AP3 --> AX4
    AP3 --> AX5

  classDef root fill:#fff6e0,stroke:#d39b00,color:#1f2a44;
  classDef node fill:#e8f0ff,stroke:#3b73b9,color:#0f1c2d;
  classDef leaf fill:#eef2f7,stroke:#5b6f82,color:#0f1c2d;
  classDef title fill:transparent,stroke:none,color:#0f1c2d;
```

- **Why appending helps**  
  Appending the new block leaves most parents intact; only the split branch and ancestors that include it change. Diff traversal prunes more quickly.

```mermaid
flowchart TB
  TitleGood["Good: append split block (minimal churn)"]:::title
    RROOT["p6' (root changed)"]:::root
    RP4["p4'"]:::node
    RP5["p5'"]:::node
    RP1["p1'"]:::node
    RP2["p2 (unchanged)"]:::node
    RP3["p3'"]:::node
    RX1["x1"]:::leaf
    RM["m (split part)"]:::leaf
    RX3["x3"]:::leaf
    RX4["x4"]:::leaf
    RX5["x5"]:::leaf
    RN["n (appended)"]:::leaf

    RROOT --> RP4
    RROOT --> RP5
    RP4 --> RP1
    RP4 --> RP2
    RP5 --> RP3
    RP1 --> RX1
    RP1 --> RM
    RP2 --> RX3
    RP2 --> RX4
    RP3 --> RX5
    RP3 --> RN

  classDef root fill:#fff6e0,stroke:#d39b00,color:#1f2a44;
  classDef node fill:#e8f0ff,stroke:#3b73b9,color:#0f1c2d;
  classDef leaf fill:#eef2f7,stroke:#5b6f82,color:#0f1c2d;
  classDef title fill:transparent,stroke:none,color:#0f1c2d;
```

- **Merging**  
  - ACE merges a block with its immediate successor when their combined row count is under ~1.5× `block_size`. The merged block keeps the lower position; the successor is deleted. After each merge pass, positions are re-sequenced (same temp-offset trick) to keep positions contiguous for later splits/merges.
  - Parent nodes are dropped and rebuilt post-merge.
  - Re-sequencing uses a large temporary offset (1,000,000) to avoid position collisions during moves; this is safe up to ~100B rows, but is disruptive and can change parent-child relationships, so heavy rebalancing is recommended only when absolutely necessary and during maintenance windows.

```mermaid
flowchart TB
  subgraph BeforeMerge["Before merge"]
    M0["pos=0  [1..80] (small)"]:::leaf --> M1["pos=1  [81..120] (small)"]:::leaf --> M2["pos=2  [121..300]"]:::leaf --> M3["pos=3  [301..nil]"]:::leaf
  end

  subgraph MergeStep["Merge step"]
    MM0["pos=0  [1..120] (merged)"]:::leaf
    MM2["pos=2  [121..300]"]:::leaf
    MM3["pos=3  [301..nil]"]:::leaf
  end

  subgraph AfterResequence["After resequence"]
    RM0["pos=0  [1..120]"]:::leaf --> RM1["pos=1  [121..300]"]:::leaf --> RM2["pos=2  [301..nil]"]:::leaf
  end

  M3 -.-> MM0
  MM3 -.-> RM0

  classDef leaf fill:#eef2f7,stroke:#5b6f82,color:#0f1c2d;
```

### Additional Split/Merge Considerations

- **Block bounds**  
  - The `range_end` of a leaf is the `range_start` of the next leaf, so `range_end` is exclusive: a key equal to it belongs to the next leaf only. Leaf hashes, CDC counters and leaf row counts all use this rule, so each row is in one leaf and is counted once.
  - CDC finds the leaf of a changed key with one probe of the leaf index on `(range_start, node_position) WHERE node_level = 0`: the leaf with the largest `range_start` that is not greater than the key, without empty leaves, or the first leaf if there is none. The bound columns have the collation of the key columns (see [Primary Key Types and the Postgres Type Boundary](#primary-key-types-and-the-postgres-type-boundary)), so this comparison has the order in which the leaves were cut. `mtree build` creates the index. A tree with a bound too large for an index entry has no index; CDC finds the same leaf on it by a scan of the leaves, only slower. A tree built by an older version must be built again.

- **Open-ended last block handling**  
  - The trailing block often has `range_end = NULL` so new inserts beyond the current max PK land there. When splitting an unbounded block, ACE temporarily discovers a max PK to create a split point, then ensures the final leaf is unbounded again so future inserts keep hitting a single tail block. This prevents new rows from “falling off” the tree after a split.

```mermaid
flowchart LR
  Before["pos=0 [1..100]"]:::leaf --> Tail["pos=1 [101..nil] (tail)"]:::leaf
  After["pos=0 [1..100]"]:::leaf --> Mid["pos=1 [101..500]"]:::leaf --> Tail2["pos=2 [500..nil] (tail reset)"]:::leaf
  classDef leaf fill:#eef2f7,stroke:#5b6f82,color:#0f1c2d;
```

- **Open-ended first block handling**  
  - The block bounds come from one node only, the reference node, so another node can have keys below the smallest key of that node. The first block (`node_position = 0`) has no lower bound: it covers every key up to its `range_end`, also the keys below its stored `range_start`. Leaf hashes, CDC dirty marking, row counts and the diff row fetch all follow this rule.
  - The stored `range_start` of the first block is still a real key, because leaves are re-sequenced by `range_start`. When ACE splits the first block, it sets this key to the smallest key of the table, so the first block keeps the smallest `range_start` and stays at position 0. Leaves with the same `range_start` keep their old order, so a tie cannot move another leaf to position 0.

- **Composite PK split points**  
  - For composite keys, split points are chosen using ordered tuples (`ROW(col1, col2, ...)`) at roughly the midpoint of the block’s row count. Bounds and inserts are bound component-wise. If a final “sliver” block would be too small, ACE drops the last split point to avoid creating a tiny trailing leaf.
  - Simple PKs pick a single midpoint value; composite PKs load and register the composite type so range updates and inserts stay consistent with the PK ordering.

- **Thresholds and rebalance guidance**  
  - Splits fire when a block grows beyond ~2× `block_size`; merges apply when neighbouring blocks together are under ~1.5× `block_size` (or ~25% thresholds in Python reference). This keeps leaf sizes within a sensible band.
  - Re-sequencing and parent rebuilds are cheap compared to leaf rehashing, but they do perturb parent-child relationships. Use heavy rebalancing (`--rebalance`) sparingly—ideally in maintenance windows—to avoid churn on hot tables.

## Diff Traversal Algorithm
- ACE compares Merkle trees across node pairs top-down. If root hashes match, the entire table is considered in sync. When a parent hash mismatches, ACE descends to its children; matching subtrees are pruned, mismatching subtrees recurse until leaves are reached. If leaves don’t align (one side has extra splits/merges), the extra leaves are treated as mismatches.
- Parent hashes are XORs of child hashes (fast to recompute). Leaf hashes are cryptographic hashes of table blocks; XOR collisions at parent levels are acceptable because leaf hashes still guard correctness.
- Edge cases:
  - **Unbalanced trees:** If one node split/merged more, traversal still walks each subtree; missing peers are flagged as mismatches.
  - **Early pruning:** Large identical subtrees are skipped after a single hash compare.
  - **Diff materialisation:** Only at mismatching leaves. Each node sends the key and an 8-byte row hash of every row in these leaves; the keys of the first node go into a map, and the other node is checked against it. Only the rows that differ are then read in full, by primary key. This is the same row search as in `table-diff` (see [Finding the Differing Rows](table_diff.md#finding-the-differing-rows)); its memory is limited by `mtree.diff.key_map_max_memory_mb` (default 512).

```mermaid
flowchart TB
  %% Two trees with a mismatching branch and extra leaf on right
  subgraph TreeL["Node A"]
    LRoot["root_A"]:::root
    LA["A1"]:::node
    LB["A2"]:::node
    L1["L1"]:::leaf
    L2["L2"]:::leaf
    L3["L3"]:::leaf
    L4["L4"]:::leaf
    LRoot --> LA
    LRoot --> LB
    LA --> L1
    LA --> L2
    LB --> L3
    LB --> L4
  end

  subgraph TreeR["Node B"]
    RRoot["root_B"]:::root
    RA["B1"]:::node
    RB["B2"]:::node
    R1["R1"]:::leaf
    R2["R2"]:::leaf
    R3["R3"]:::leaf
    R4["R4"]:::leaf
    RExtra["R_extra"]:::leaf
    RRoot --> RA
    RRoot --> RB
    RA --> R1
    RA --> R2
    RB --> R3
    RB --> R4
    RB --> RExtra
  end

  %% Traversal annotations
  LRoot -. "hash mismatch" .- RRoot
  LA -. "hash match (prune)" .- RA
  LB -. "hash mismatch" .- RB
  L3 -. "leaf mismatch" .- R3
  L4 -. "leaf mismatch" .- R4
  RB -. "extra leaf" .-> RExtra

  classDef root fill:#fff6e0,stroke:#d39b00,color:#1f2a44;
  classDef node fill:#e8f0ff,stroke:#3b73b9,color:#0f1c2d;
  classDef leaf fill:#eef2f7,stroke:#5b6f82,color:#0f1c2d;
```

```mermaid
flowchart TB
  %% Balanced trees where only one leaf differs
  subgraph TreeL2["Node A"]
    LRoot2["root_A"]:::root
    LA2["A1"]:::node
    LB2["A2"]:::node
    L1a["L1"]:::leaf
    L2a["L2"]:::leaf
    L3a["L3"]:::leaf
    L4a["L4"]:::leaf
    LRoot2 --> LA2
    LRoot2 --> LB2
    LA2 --> L1a
    LA2 --> L2a
    LB2 --> L3a
    LB2 --> L4a
  end

  subgraph TreeR2["Node B"]
    RRoot2["root_B"]:::root
    RA2["B1"]:::node
    RB2["B2"]:::node
    R1a["R1"]:::leaf
    R2a["R2_diff"]:::leaf
    R3a["R3"]:::leaf
    R4a["R4"]:::leaf
    RRoot2 --> RA2
    RRoot2 --> RB2
    RA2 --> R1a
    RA2 --> R2a
    RB2 --> R3a
    RB2 --> R4a
  end

  LRoot2 -. "hash mismatch" .- RRoot2
  LA2 -. "hash mismatch" .- RA2
  LB2 -. "hash match (prune)" .- RB2
  L1a -. "match" .- R1a
  L2a -. "leaf mismatch" .- R2a

  classDef root fill:#fff6e0,stroke:#d39b00,color:#1f2a44;
  classDef node fill:#e8f0ff,stroke:#3b73b9,color:#0f1c2d;
  classDef leaf fill:#eef2f7,stroke:#5b6f82,color:#0f1c2d;
```

Notes:
- Traversal proceeds until leaves are aligned or exhausted; missing peers (extra leaves) are flagged.
- Parent XOR hashes speed pruning; leaf cryptographic hashes guard correctness.
- Diffs are materialised only at mismatching leaves, limiting database reads.
- In the unbalanced example above, the right-side tree has an extra leaf (`R_extra`). ACE descends until it exhausts matching parents; when it sees that `RB` has a child with no peer, it records that entire extra leaf as a mismatch (representing rows present only on Node B). Similarly, if Node A had more leaves, those would be marked as present-only-on-A. This ensures asymmetric splits/merges still surface as drift.

## Operational Details and Limits

- **Schema objects and lifecycle**: Build creates `ace_mtree_<schema>_<table>` plus a composite PK type when needed, metadata rows (block size, counts, timestamps), and adds the table to a publication/slot. Teardown drops these. Updates/diffs reuse the metadata; changing `block_size` requires a rebuild.
- **Block size reuse**: `UpdateMtree` reads block size from metadata; you cannot “resize” a tree via update. Rebuild if you need a different block size.
- **CDC drift and slot health**: If the logical slot is dropped or lags, WAL can bloat and trees become stale. Recover by rebuilding (init + build) and recreating the slot/publication entry. `--no-cdc` means you are diffing stale trees unless you run a rebuild first.
- **Rebalance caveats**: `--rebalance` re-sequences leaves with a large temp offset and rebuilds parents; this is disruptive to parent/child hashes and can slow subsequent diffs temporarily. Use it sparingly, ideally in maintenance windows.
- **XOR vs hash-of-hash**: Parent XORs are chosen for speed and incremental updates. Leaf hashes remain cryptographic; XOR parents are for pruning, not integrity on their own. Collisions at parent levels are extremely unlikely to hide a leaf difference because leaves are still compared directly on mismatch paths.
- **Mtree-specific tuning knobs**: `max_cpu_ratio` influences worker count and pool sizing; `batch_size` controls how many ranges are compared per DB round-trip in diffs. Higher values increase throughput but raise DB and network load.
- **Error handling**: If splits/merges or parent rebuilds fail (e.g., type issues, missing metadata), `update`/`diff` aborts; the remedy is usually to fix the schema/state and rerun, or rebuild the tree when metadata and actual table diverge.

### Primary Key Types and the Postgres Type Boundary

The client never orders key values and never decides their equality by the type. A key value leaves the server only as the output of its type, read in the text result format, and it goes back to the server as a parameter of the type of the column without a type modifier: `$n::type`, read with the input function of the type. One path is an exception: the ranges of the diff (below) get the bounds as arrays of text and cast each element to the key type, and such a cast uses a cast from `text` that a user created with `CREATE CAST` in place of the input function. Every order of keys, and the ranges of the diff, come from the server, with the type and the collation of the key column. The rows of two nodes are paired by the `value::text` of the key, byte by byte (see the rule of equality in [table_diff.md](table_diff.md#rule-of-equality)): two keys that are equal for the type but have another text, such as `1.0` and `1.00` of a `numeric` key, are two keys, and each row is a row of one node only; two keys with the same text, such as `'a'` and `'a  '` of a `bpchar` key, are one key.

The diff builds the key ranges to compare from the bounds of the mismatched leaves of both nodes. After an update the leaves of two nodes can have different bounds, so the ranges come from the bounds of both nodes together. The first node of the pair sorts these bounds, removes the ones that are equal for the type (`1.0` and `1.00` of a `numeric` key are one bound; this changes only which ranges are read, not how the rows in them are paired), and keeps only the ranges that overlap a mismatched leaf. The bounds go to that query as arrays of text and are cast to the type of the key column with the collation of the column.

So the order of the ranges of the diff is the order of the primary key index for every key type whose cast from `text` gives the same value as its input function: `text` in any collation, `enum`, `citext`, `numeric`, domains, and types that the driver of ACE does not know. Key columns of type `oid` or of a reg* type are not covered, because ACE does not match catalog objects between nodes. A cast from `text` to the key type that a user created with `CREATE CAST` is used here in place of the input function. If it gives another value, a bound moves to another key: a mismatched leaf `[1, 2)` can become `[2, 3)`, and key `1` is never compared.

The key types and the collations of the key columns must be the same on every node. The checks of the task stop with an error when the name of a key type or the collation of a key column differs on a node. The collations are compared by the settings that decide the order: the provider and the determinism; for libc the locale of `LC_COLLATE`; for ICU the ICU locale and the ICU rules; for the builtin provider its locale. For the default collation these are the settings of the database. Spellings of one libc locale are the same locale: `en_US.UTF-8` and `en_US.utf8`, or `POSIX` and `C`. The `LC_COLLATE` of a database with the ICU or the builtin provider is not compared, because it does not change the order of the key. A collation other than the default one must also have the same schema-qualified name on every node: two collations with the same definition under other names stop the task too. The version of the collation library is not compared: another ICU or glibc version on a node can order some values in another way, and this is not detected. The checks compare only the name of each key type, not its definition. Keep the definitions of the key types the same on every node: the label order of an `enum`, the base type of a domain, the fields of a composite type. The checks do not compare them, and with another definition on a node the ranges of the diff, built in the order of one node, can miss rows of the other node.

The tree table keeps the bounds of the leaves in columns of the cast type of the key column (the type without a type modifier; for a domain, its base type), with the collation of the key column. For a composite key the bound columns have a composite type, and each of its attributes has the cast type and the collation of its key column. So every comparison of a key with a stored bound follows the order of the primary key index, also where no column of the table takes part in it: the CDC counters of the leaves, the order of the leaves after a split, and the row counts of the rebalance. `mtree update` and `mtree table-diff` compare the bound columns of the tree with the key columns on every node and stop with an error when they differ, for example on a tree built by an earlier ACE with bounds in the default collation of the database. Such a tree must be built again with `mtree teardown-table` and `mtree build`. A change of the key itself (another type, collation or order of the key columns) is found before this check by the recorded table shape, which marks the tree as not valid.

### Observability and Teardown
- **Task records**: Mtree runs are recorded in `ace_tasks.db` (table `ace_tasks`) with context about block size, nodes, and statuses. Check logs for counts of dirty blocks, splits/merges applied, parent rebuilds, and extra-leaf mismatches during diff traversal.
- **Slot health**: Monitor logical slot lag/WAL retention; a bloated slot suggests `update` hasn’t consumed changes. If the slot is dropped or stale, rebuild (init + build) and recreate the slot/publication entry.
- **Teardown/reset**: Prefer the built-in `teardown`/`teardown-table` commands to remove mtree artifacts (mtree table, composite type, metadata, publication entry). Use manual drops only if automation fails, then rebuild with the desired block size and resume CDC.
