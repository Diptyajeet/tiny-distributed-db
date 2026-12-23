# Transactions

## Many versions of each row

Nothing is overwritten. Each change adds a new **version** of a key, stamped with the Raft log index of the entry that made it. This is called multi-version concurrency control, or **MVCC**. Because every node applies the same log, every node has the same versions.

A transaction reads as of one version number, its **snapshot**. It sees the newest version of each key at or below that number, plus its own changes. Readers never block writers, and writers never block readers.

## The life of a transaction

1. **`BEGIN`** picks the newest committed version as the snapshot, after the leader has proved that it still leads.
2. **Statements** read from the snapshot. Writes are kept in the leader's memory, where nobody else can see them. A statement that fails is undone, and the transaction stays open.
3. **`COMMIT`** puts all the changes into one Raft entry, together with the snapshot number.
4. **Every node applies the entry** and checks whether any key it writes has a version newer than the snapshot. If so, somebody else committed first and the transaction is rejected. If not, all its changes take effect at once.

This is **snapshot isolation**, and the rule in step 4 is **first committer wins**. The check runs while the entry is applied, not before it is proposed. That gives one order for all transactions, the order of the log, with no locks and no deadlocks.

The code is `Store.applyTxn` in `internal/mvcc/store.go`.

## What can go wrong, and what cannot

| Anomaly | Possible? | Test in `internal/mvcc/mvcc_test.go` |
|---|---|---|
| Reading changes that were not committed | No | `TestNoDirtyRead` |
| The same query giving two answers in one transaction | No | `TestRepeatableReadAndNoPhantoms` |
| Two increments ending up as one (lost update) | No | `TestNoLostUpdate` |
| **Write skew** | **Yes**, in `BEGIN ... COMMIT` | `TestWriteSkew` |

**Write skew** needs two transactions that each read what the other changes. Say a hospital needs at least one doctor on call, and Alice and Bob both are:

1. Alice's transaction sees that Bob is on call, and takes Alice off.
2. At the same moment, Bob's transaction sees that Alice is on call, and takes Bob off.
3. They changed different rows, so there is no conflict and both commit. Nobody is on call.

To prevent it, make both transactions write to a common row. For example, add `UPDATE shifts SET version = version + 1 WHERE day = 'monday'` to each. The second one to commit then gets a conflict.

**Single statements do not have this problem.** Outside `BEGIN`, a statement that writes also checks that nothing it *read* has changed. If something has, it runs again automatically. Each single statement therefore acts as if it ran alone, at one instant.

## Errors

| Code | Meaning | What to do |
|---|---|---|
| `conflict` | Another transaction committed first | Start again from `BEGIN` |
| `aborted` | The transaction is gone and had no effect, for example after a leader change | Start again from `BEGIN` |
| `too_old` | The snapshot was already cleaned up | Start again from `BEGIN` |
| `unknown_outcome`, `timeout` | The write may or may not have happened | Send the same request again, with the same session and sequence number |

`Client.Transact` in `internal/client/client.go` does all of this for you.

## Safe retries

If the leader crashes just after you send `COMMIT`, was it saved? Trying again could apply it twice. Giving up could lose it.

So each client opens a **session** and numbers its requests. The number is part of the Raft entry, and every node remembers the last number and the reply for each session. When a request is applied a second time, the stored reply is returned and nothing changes. This works even after a leader change, because the memory is replicated like all other data.

One case is subtle. When a client asks about a `COMMIT` that this leader does not know, the first attempt may still be in the log, waiting to be committed. Looking at the current state would wrongly say "it did not happen". So the leader puts the *question* into the log as well, after any earlier attempt, and answers once that entry is applied. If a new leader overwrites the question, the answer is "unknown", not "no".

**Limits:** 10,000 sessions are remembered, and the least recently used is forgotten first. A client that sends no session number gets no such protection.

## Cleaning up

Old versions are removed once no open transaction can read them. The leader proposes a **watermark**, and every node removes what lies below it, a few thousand versions at a time. A transaction that is idle for 60 seconds is ended, so that a client that vanished cannot block this.
