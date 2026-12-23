# Architecture

Every node runs the same program. One of them is the **leader**, and it runs all SQL. The others are **followers**: they store the same data and take over if the leader fails.

Each layer uses only the one below it:

```
client      internal/client    finds the leader, retries safely
server      internal/server    HTTP and TCP, one loop that owns the engine
SQL         internal/sql       text to plan to reads and writes of keys
engine      internal/engine    sessions, open transactions, commit and retry
MVCC        internal/mvcc      versions of keys, conflict checks (the state machine)
replica     internal/replica   connects Raft to the disk and the state machine
Raft        internal/raft      pure logic: no disk, network, clock or goroutines
storage     internal/storage   a crash-safe ordered key-value store
```

## The main idea: keep decisions apart from side effects

`internal/raft` never does I/O. You give it ticks and messages, and it returns a `Ready` value that lists what to do: save these entries, send these messages, apply these commands. `internal/replica` carries that out, always in the same order.

Because of this split, the simulator can run the real code. It replaces only the edges: the clock, the network, the disk and the random numbers. Everything else is identical in the server, in the tests and in the browser demo.

## The path of one write

`INSERT INTO users VALUES (1, 'Ada')`

1. **Client.** `Client.Exec` adds a session and a sequence number, and sends a POST to `/v1/sql`. A follower answers with a redirect to the leader.
2. **Parse.** `handleSQL` in `internal/server/api.go` turns the text into a syntax tree. Mistakes are reported with their line and column, and never reach the cluster.
3. **Pick a snapshot.** `Engine.begin` asks Raft for a read index. The leader exchanges heartbeats with a majority to prove that it still leads. The transaction then reads the state as of the newest committed entry.
4. **Run.** `runInsert` in `internal/sql/exec.go` checks types and constraints, and buffers one key for the row and one for each index entry. Nothing has changed yet.
5. **Propose.** `Engine.exec` encodes the buffered writes, the keys that were read and the snapshot version into one command, and appends it to the leader's Raft log.
6. **Replicate.** The leader sends the entry to the followers. Every node, the leader included, flushes it to its write-ahead log before counting as having it. Requests that arrive together share one flush.
7. **Commit.** Once a majority has the entry on disk, it is committed and will never be lost.
8. **Apply.** Every node runs `Store.Apply` on the entry. It checks for conflicts: did any of these keys change after the snapshot? All nodes see the same entries in the same order, so all reach the same answer. If there is no conflict, new versions of the keys are written, stamped with the entry's log index.
9. **Answer.** The leader's callback fires with the result. After a conflict, a single statement runs again from step 3.

If the leader dies between steps 5 and 9, the client gets no answer and sends the same session and sequence number to the next leader. If the entry survived, the stored reply comes back. If not, the statement runs now.

## The path of one read

`SELECT name FROM users WHERE id = 1`

1. **Client and parsing** work as for a write.
2. **Prove leadership.** `Node.ReadIndex` in `internal/raft/node.go` notes the commit index and sends heartbeats. When a majority has answered, no other leader can have committed anything newer before the read began. Many waiting reads share one round.
3. **Catch up.** The replica waits until it has applied everything up to that index.
4. **Plan.** `planSelect` sees that `id` is the primary key and picks a point lookup. `EXPLAIN` shows this choice.
5. **Look up.** `Reader.Get` finds the newest version of the key at or below the snapshot. Storage checks the memtable first, then the files. Bloom filters let it skip files that cannot contain the key.
6. **Answer.** Nothing is written to the Raft log, which is why reads are about three times faster than writes.

## Who runs what

In the server, one goroutine (`Node.loop` in `internal/server/node.go`) owns the engine. HTTP handlers send it functions to run and wait for a callback, so the engine needs no locks. Two things happen elsewhere: a statement's reads run in their own goroutine, because a long scan must not delay heartbeats, and storage flushes and compacts files in the background.
