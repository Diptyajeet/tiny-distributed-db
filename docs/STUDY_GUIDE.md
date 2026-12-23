# Study guide

For explaining this project in an interview, or learning from it. Play with the [demo](https://diptyajeet.github.io/tiny-distributed-db/) first: it makes the rest easier to picture.

## Reading order

About 11,000 lines of code, without the tests. In this order, each step uses only what came before.

1. **[ARCHITECTURE.md](ARCHITECTURE.md)**: the path of one write.
2. **`internal/storage/wal.go`**, then `DB.Write` and `DB.recover` in **`internal/storage/db.go`**: how a write survives a crash.
3. **`internal/storage/compact.go`**: how files are merged, and when a deletion may be forgotten.
4. **`internal/raft/types.go`**, then **`internal/raft/node.go`**: start with `Step`, `campaign`, `handleAppend` and `maybeCommit`.
5. **`internal/replica/replica.go`**: `Process` ties Raft to the disk.
6. **`internal/mvcc/store.go`**: `applyTxn` is the heart of the transactions.
7. **`internal/engine/engine.go`**: `Exec` and `Commit`, including uncertain commits.
8. **`internal/sql/plan.go`** and **`internal/sql/exec.go`**: from a syntax tree to rows.
9. **`internal/sim/cluster.go`** and **`internal/sim/chaos_test.go`**: how all of it is tested.
10. **`internal/server/node.go`**: the loop that runs a real node.

A good exercise: run `go test ./internal/sim -run '^TestChaosSeeds$' -seed=841 -nodes=3`, then undo the fix in `Engine.Commit` (turn `ErrUnknown` back into `ErrAborted` where a probe was replaced) and run it again.

## 25 interview questions

### Overview

**1. What did you build?**
A distributed SQL database in Go, using only the standard library. Several nodes hold the same data and agree on every change through Raft. It has crash-safe storage, transactions, SQL, and a simulator that tests all of it under crashes and network faults.

**2. What happens when a client sends an INSERT?**
The leader parses it, reads from a snapshot, and buffers the change. It then puts the change into the Raft log. Once a majority has it on disk, every node applies it, and the client gets an answer. See `Engine.exec` in `internal/engine/engine.go`.

**3. Where does it stand in the CAP theorem?**
It is CP. When the network splits, the side with a majority keeps working. The other side refuses both reads and writes, because it cannot know whether its data is current. `TestMinorityLeaderStepsDown` in `internal/sim/raft_test.go` covers this.

### Storage

**4. Why a write-ahead log?**
Appending to one file and flushing it is fast and can be checked after a crash. Updating sorted files in place is slow, and a crash could leave them half written. See `internal/storage/wal.go`.

**5. How do you tell a half-written record from a good one?**
Each record has its length and a checksum. Replay stops at the first record that does not match. That write was never acknowledged, because its flush had not finished. See `replayWAL` in `internal/storage/wal.go`.

**6. LSM tree or B-tree: why this one?**
An LSM tree turns random writes into sequential ones and never changes a file in place, which makes crash safety simpler. The price is that reads may check several files, and that data is rewritten during compaction. Bloom filters and a block cache reduce the read cost.

**7. When may compaction drop a tombstone?**
When no reader needs an older version, and no deeper level can still hold the key. Dropping it too early would bring deleted data back. See `DB.merge` in `internal/storage/compact.go`.

**8. What do you do when fsync fails?**
Stop. The operating system may have dropped the data while reporting success for the next call, so trying again proves nothing. The error is kept for good and the node exits. See `DB.commit` in `internal/storage/db.go`, and `TestFailedSyncIsSticky`.

### Raft

**9. Why can there not be two leaders in one term?**
Winning takes votes from a majority, each node votes once per term, and any two majorities share a node. The vote is saved to disk before it is sent, so not even a crash allows a second vote. See `TestVoteIsPersistedWithItsReply` in `internal/raft/raft_test.go`.

**10. How does a new leader have all committed entries?**
A committed entry is on a majority. A candidate needs votes from a majority, and nodes refuse candidates whose log is behind theirs. At least one voter has the entry, so the winner must have it too. See `raftLog.upToDate` in `internal/raft/log.go`.

**11. Why does a new leader write an empty entry?**
Counting copies is only safe for entries of the leader's own term. An older entry on a majority can still be overwritten. Once the empty entry is committed, everything before it is too. See `becomeLeader` and `maybeCommit` in `internal/raft/node.go`.

**12. How do you make sure that reads are not stale?**
The leader notes its commit index, checks with a majority that it still leads, and waits until it has applied that index. This is called ReadIndex. It does not depend on clocks. See `Node.ReadIndex` in `internal/raft/node.go`.

**13. What is pre-vote for?**
A node that was cut off keeps timing out. Without pre-vote it would come back with a high term and force a pointless election. With it, the node first asks whether it could win, and changes nothing if it could not. See `campaign` in `internal/raft/node.go`, and `TestReturningNodeDoesNotDisruptLeader`.

**14. How does a follower that is far behind catch up?**
If the leader still has the entries, it sends them. If they were already deleted, it sends a snapshot of all data. See `sendAppend` in `internal/raft/node.go`, and `TestLaggingNodeCatchesUpBySnapshot`.

**15. Why does Raft do no I/O itself?**
It returns a list of things to do, and the caller does them. The same code then runs in a real server and in a simulator, and it can be tested without threads or timers. See `Ready` in `internal/raft/types.go`.

### Transactions

**16. What isolation level is this?**
Snapshot isolation for `BEGIN ... COMMIT`. Single statements are stronger: they also check what they read, so they are linearizable. See `TrackReads` in `internal/mvcc/tx.go`.

**17. What is write skew? Show an example.**
Two transactions read the same data and change different rows, so neither sees a conflict. With two doctors on call, each signs off because the other is still there. To prevent it, both transactions can write to a shared row. See `TestWriteSkew` in `internal/mvcc/mvcc_test.go`.

**18. Where are conflicts detected, and why there?**
When the entry is applied, on every node. By then its place in the log is fixed, so all nodes decide the same way without locks. See `Store.applyTxn` in `internal/mvcc/store.go`.

**19. The leader crashes right after COMMIT. What does the client do?**
It sends the same COMMIT with the same session and sequence number to the next leader. If the first attempt was applied, the stored reply comes back. If not, the client learns that for certain and starts over. See `Engine.Commit` in `internal/engine/engine.go`.

**20. Why must applying an entry be deterministic?**
Every node runs it separately, and all must reach the same state. So it may not use the clock, random numbers or the order of a Go map. Even cleanup is a command in the log. See `Store.Apply` in `internal/mvcc/store.go`.

### SQL

**21. How is a row stored?**
As one key and one value. The key holds the table, the index and the primary key, and is encoded so that keys sort like the values. A range query is then a scan between two keys. See `encodeKey` in `internal/sql/encoding.go`.

**22. How are UNIQUE constraints kept when two clients insert at once?**
Both write the same index key, so the normal conflict check rejects the second one. See `indexEntry` in `internal/sql/catalog.go`, and `TestUniqueHoldsUnderConcurrency`.

**23. How does the planner choose an index?**
By fixed rules: a unique lookup, then equality on the first columns, then a range, then a full scan. It has no statistics, so it can choose badly for joins. Results are still right, because each row is checked against the whole condition. See `internal/sql/plan.go`.

### Testing

**24. How do you test something that fails only in rare cases?**
With a deterministic simulator. One seed decides every delay and crash, thousands of runs take about a minute, and each failure can be replayed. Seed 841 found a bug in which a committed transfer ran twice. See `internal/sim/cluster.go` and [TESTING.md](TESTING.md#bugs-it-found).

**25. What would you change before using it in production?**
Authentication and encryption first. Then changing the membership of a running cluster, snapshots sent in pieces instead of from memory, backups, and splitting the data over several Raft groups so that it can grow. It would also need long tests on real machines.

## Five features to add yourself

From easy to hard. Each has a clear place to start and a way to know that it works.

1. **`UPPER`, `LOWER` and `LENGTH`.** Function calls already parse, for aggregates. Start in `internal/sql/eval.go`, and add cases to `internal/sql/testdata/expressions.sql`.
2. **`DROP INDEX`.** Add it to the parser, remove the index from the table's description and delete its keys with `DropRange`. Follow `dropTable` in `internal/sql/catalog.go`. Extend `TestSchemaChangeConflictsWithWrites`.
3. **Use an index for `IN`.** Treat `id IN (1, 2, 3)` as three lookups. Start in `internal/sql/plan.go`. `TestIndexedQueriesMatchFullScans` will tell you if results change.
4. **Reads from followers.** A follower asks the leader for a read index, waits until it has applied that far, and answers from its own data. Start with `Node.ReadIndex` in `internal/raft/node.go`, and let the registers in `internal/sim/chaos_test.go` read from followers. The linearizability check must still pass.
5. **Changing the membership of a running cluster.** Add or remove one node at a time through a log entry, as in chapter 4 of Diego Ongaro's dissertation. This touches `quorumOf` and the voting code in `internal/raft/node.go`. Add membership changes to the simulator before you trust it.
