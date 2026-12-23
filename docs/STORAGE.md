# Storage

`internal/storage` is an ordered key-value store built as a **log-structured merge tree** (LSM tree). It never changes a file in place. It appends to a log, keeps recent data sorted in memory, and writes sorted files that are later merged.

## Writing

1. `DB.Write` takes a batch, which is applied completely or not at all.
2. The batch is appended to the **write-ahead log** (WAL) with a CRC-32C checksum. If the caller asked for durability, the file is flushed with `fsync`. Writers that arrive at the same time are grouped into one flush.
3. The batch goes into the **memtable**, a sorted structure in memory.
4. When the memtable reaches 4 MiB, it is written out as an **SSTable**, a sorted file that never changes. A new WAL starts.

## Reading

`DB.Get` looks in the memtable, then in the files from newest to oldest. Two things keep that fast:

- A **bloom filter** per file answers "this key is certainly not here" without touching the data. It holds keys, and also the key prefixes that MVCC uses to find all versions of one key.
- A **block cache** keeps decoded 4 KiB blocks in memory.

Every block has a checksum. A damaged block causes an error, never a wrong answer.

## Compaction

Without cleanup, reads would have to check more and more files. **Compaction** merges files and drops values that nobody can see any more.

New files land in level 0, where they may overlap. Level 0 merges into level 1, and each level from 1 on has files that do not overlap. Each level may be ten times larger than the one before.

A deletion is itself a record, called a tombstone. It can be dropped only when no older value of that key could remain in a deeper level, or the old value would come back.

## The manifest

The `MANIFEST` file lists the live files. Each change writes a complete new manifest to a temporary file, flushes it, and renames it over the old one. After a crash there is either the old list or the new one, never half of each.

The order of steps matters more than the steps themselves: a new table is flushed before a manifest names it, and old files are deleted only after the manifest stops naming them.

## Recovery

`DB.recover` runs at every start:

1. Read the manifest and open its files.
2. Replay the WAL files that are not yet covered by tables.
3. If the newest WAL ends in an incomplete record, stop there. That write was never acknowledged, because the flush had not finished.
4. Write the recovered data to a table, start a fresh WAL, and delete leftovers.

An incomplete record anywhere but the end of the newest WAL is reported as corruption.

## When a flush fails

After a failed `fsync`, the operating system may have thrown the data away while still reporting success for the next flush. So the first failed write or flush stops the store for good, and the node exits. Restarting it recovers from what is really on disk.

## Known limits

- **Damage to the newest WAL looks like an unfinished write.** Both show up as a record with a bad checksum, and the store cannot tell which it is. It keeps everything before that record. If a disk damages data that was already flushed, that node could lose entries it has promised to keep, which Raft does not protect against.
- **On Windows, directory changes are not flushed explicitly**, because Go offers no portable way to do it. The store relies on NTFS journaling its own metadata. File contents are flushed on every system. On Linux and macOS, directories are flushed as well.
- **Two processes must not share a directory.** A `NODE` file stops a different node from using it by mistake, and a second copy of the same node fails because its ports are taken.

## How it is tested

`internal/storage/memfs.go` is a file system in memory that can lose power at any write, flush, rename or delete. After a crash it keeps only what was flushed, plus random parts of the rest. The tests crash the store at more than a thousand different operations and check that every acknowledged write is still there and that no batch is half applied.
