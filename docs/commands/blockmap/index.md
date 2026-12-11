# Block Map Commands

!!! warning "Experimental feature"

    blockmap is an experimental feature. Its commands, options and stored objects can change in a later release without an upgrade path. Do not use it on a production system yet. `ace mtree` stays available.

A block map is an ordered list of block hashes of a table, stored on every node. Logical decoding keeps it fresh: a change marks the block of its row dirty, and only dirty blocks are hashed again. `table-diff` then compares the block lists of the nodes and reads only the rows of the blocks that differ. For a large table that changes slowly, this is much cheaper than a full comparison.

The command group is `ace blockmap`, with the short name `ace bmap`.

| Command | What it does |
|---|---|
| `ace blockmap init [cluster]` | Creates the schema, the publication and the replication slot of blockmap on every node. It changes no node if a schema, a publication or a slot with these names already exists on one of them. |
| `ace blockmap build [cluster] <table>` | Cuts the table into blocks on the node with the most rows, hashes the blocks on every node and stores them. All nodes get the same blocks. On every node it hashes the blocks in the snapshot of a temporary replication slot, like the first copy of a table in logical replication. The slot is created only after the transactions that run at that moment have ended, so build waits for them, also for prepared transactions. Build stores the block lists only while no other blockmap command reads the replication slot of blockmap on any node, so it waits until `blockmap listen` stops (see Limits). It then reads the changes of the table that came after its snapshot from its temporary slot and marks their blocks dirty. |
| `ace blockmap listen [cluster]` | Reads the replication slot until stopped and marks blocks dirty. From time to time it hashes dirty blocks again, a limited number at a time (see Dirty blocks). |
| `ace blockmap update [cluster]` | Hashes all dirty blocks again. If no other process reads the replication slot, it first reads the slot up to now. It can run while listen runs, but not while a build replaces the block list of a table that already has one. A block that another session hashes at the same time is skipped. If it is still dirty after that, a later `update` or listen hashes it. |
| `ace blockmap table-diff [cluster] <table>` | The same command as `ace table-diff`. |
| `ace blockmap teardown-table [cluster] <table>` | Removes the block list of a table. |
| `ace blockmap teardown [cluster]` | Removes the schema of blockmap and the publication and the slot that `blockmap init` created. A node without blockmap is not changed. Without `--force`, it does not run while another process uses the slot, and it never ends such a process. |

## How table-diff uses a block list

When the table has a block list on every node, `table-diff`:

1. reads the replication slot of the node up to now, so that every change marks its block. If another process, such as `blockmap listen` or `blockmap build`, reads the slot, table-diff does not wait for it: it uses the marks made so far, and a change that is not marked yet is found by a later comparison. It then prints a warning, and when the comparison ends it exits with code `3` (incomplete);
2. hashes the dirty blocks of the table again;
3. compares the block hashes of the nodes. A block that is still dirty counts as different;
4. compares the rows of the blocks that differ, in the usual way. If all blocks are equal, it reports no differences without reading the table.

table-diff compares the whole table, as without blockmap, when the table has no block list, when the block lists of the nodes come from different builds, when a block list was built with another version of the row hash, or before a change of the key or of the columns or a rewrite of the table, such as TRUNCATE, VACUUM FULL or CLUSTER (run `blockmap build` again), when more than 30% of the blocks are dirty on a node, when `blockmap teardown-table` or `blockmap teardown` runs, when a `blockmap build` stores its block lists or the definition of the table changes while the block lists are compared (table-diff does not check the definition again while it compares the rows), when a strict limit of connections per node (`--max-connections` or `ace.yaml`) is below 2: table-diff uses one connection and one replication connection per node for the steps above, when more than 1000 blocks differ, with `--table-filter`, with `--schedule`, with `--against-origin` or `--until`, and with the sample slicer (`--slicer sample`), which takes no row filter.

## Commands that run at the same time

Every blockmap command shows what it does in the `application_name` of its sessions, as a claim of one or more letters:

| Letter | Meaning | Commands |
|---|---|---|
| `x` | exclusive work with blockmap on the node | `init`, `teardown`, `teardown-table` |
| `s` | reads the replication slot of blockmap | `listen` for its whole run; `update`, `table-diff` and `build` while they read the slot or store block lists |
| `b` | a build runs | `build` |
| `u` | an update runs, or a build replaces a block list that already exists | `update`; `build` of a table that already has a block list |

Two commands conflict when one of them shows `x`, or when they show a common letter. A command that finds a conflict on a node stops before it changes anything, with exit code `4`; the error names the node and the other command. The exceptions:

- table-diff does not stop on `x`: it compares the whole table, as without blockmap.
- When another command reads the slot (`s`), table-diff does not read it and exits with code `3` when the comparison ends, and update only hashes the dirty blocks again.
- listen and build wait for `s`: they try again from time to time, and write each failed try to the log with the command, the host and the process id that are in their way. They take `s` node by node in the order of the node names, and keep the nodes that they already have. Stop the command that waits if you do not want to wait.

A command checks its whole claim when it starts. When it adds a letter later (`s`, or `u` when build finds that the table already has a block list), only a command that shows the same letter is in its way. A command that starts after this check sees the first command and stops, so the first command does not need to stop for it.

So only one build runs at a time, update and a build that replaces a block list do not run at the same time, and `init`, `teardown` and `teardown-table` do not run while any other blockmap command runs. `blockmap teardown` with `--force` does not look at the claims.

A claim lives in the server sessions of the command and ends with them, also when the ACE process dies. The server can keep the session of a dead process for some time; the error shows its process id, so that you can end that session on the node. The claims work only with direct connections to the nodes (see the limits below).

## Dirty blocks

listen, update and table-diff hash a dirty block again in a transaction of its own that locks the row of the block. A mark of the block waits for this transaction, and a block that another session hashes at the same time is skipped. listen hashes up to `--rehash-batch` dirty blocks on a node each `--rehash-interval`, in block order and table by table, and goes on from the same place the next time. table-diff hashes the dirty blocks of its table before the comparison; a block that another session holds is skipped, and if it is still dirty when table-diff reads the hashes, its rows are compared. The run timeout of table-diff applies to the comparison of the rows, not to this work.

## Options

`build`: `--block-size` (rows per block, default 10000), `--workers` (hashing workers per node, default 4).

`listen`: `--rehash-interval` (how often listen hashes dirty blocks again, default 10s), `--rehash-batch` (largest number of dirty blocks that listen hashes again on a node each interval, default 1000).

The names of the schema, the publication and the slot are in the `blockmap` section of `ace.yaml`. Each name must not be longer than 63 bytes. Only `blockmap init` reads the names of the publication and the slot: it records them in the schema of blockmap, and the other commands use the recorded names. A new name in `ace.yaml` takes effect after `blockmap teardown` and `blockmap init`. The other commands find blockmap by the schema name in `ace.yaml`, so change `blockmap.schema` only after `blockmap teardown`; with another schema name, teardown does not find the objects of the old one. If the name was already changed, set the old name back, run `blockmap teardown`, and then set the new name and run `blockmap init`. blockmap init refuses a schema that it did not create, and a publication or a replication slot that exists on the node.

## Limits of this version

- blockmap assumes that ACE connects to each node directly, without a connection pooler. A claim lives in the server session of a connection, and a pooler can move the next query of a command to another session.
- `blockmap build` hashes while `blockmap listen` runs, but it does not stop listen. If listen runs, build warns at the start, and after the hashing it waits without a time limit until listen stops. Stop listen to let build finish, and start listen again after build: listen reads the block lists only when it starts. While build waits, its temporary replication slot keeps the WAL.
- Only blockmap commands may read the slot of blockmap. A process outside blockmap that reads the slot and moves its confirmed position takes changes that no blockmap command sees: their blocks stay clean, and table-diff can miss differences in them. blockmap does not detect this. After such a read, run `blockmap build` again for all tables. When a process outside blockmap uses the slot of blockmap, `blockmap listen` tries again from time to time. listen stops when the block lists changed while it did not read the slot, which can happen only after `blockmap teardown` with `--force`. listen also stops when the primary key of a table changes: run `blockmap build` for the table again.
- build stores the block list of a node in one transaction. If build stops before this transaction commits, it stores nothing on the node where it stopped, but the nodes before it keep the new block list. Then the block lists come from different builds, and table-diff compares the whole table until `blockmap build` runs again. An error after the commit on the last node can leave block lists from one build that table-diff uses. After any error of build, run `blockmap build` again before you rely on the block lists of the table.
- Build needs one more replication slot on every node while it runs (`max_replication_slots`). This slot keeps the WAL from the start of the hashing until build ends.
- Logical decoding can give a transaction a short time before new snapshots see it: the commit record is written before the transaction becomes visible, and with a synchronous standby the transaction can wait there long. If a block is hashed again in this window, its hash misses the change and stays wrong until the next change of the block, so table-diff can report a difference that does not exist or miss one that exists. A new `blockmap build` removes the wrong hashes made so far, but a later change can fall in the window again. For an exact comparison, compare the whole table, for example with `--slicer sample`, which does not use the block lists.
- blockmap sends a standby status update every 10 seconds, so `wal_sender_timeout` must be longer than that. Its default is 60 seconds.
- A rename of an enum label or a change of a composite type changes the text of rows without a change in the slot, and blockmap does not see it. Run `blockmap build` again for the tables that use such a type in a column.
- Blocks are not split or merged. If blocks become uneven, run `blockmap build` again.
- Only plain, logged tables with a primary key are supported. Build refuses a key that another node orders in another way by its collation. It supports only key columns of base types: it refuses a key column of an enum, composite, range, multirange or array type, also through a domain. A primary key on a domain with NOT NULL is not supported: build cannot store the open bounds of the first and the last block. The replica identity must be DEFAULT, or USING INDEX on an index with exactly the primary key columns.
- Every node must have block lists of the same tables: run `blockmap build` and `blockmap teardown-table` for all nodes.
