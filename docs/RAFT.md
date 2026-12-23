# Raft

Raft makes several machines agree on one ordered list of commands, the **log**. If every node applies the same commands in the same order, every node ends up with the same data.

The code is in `internal/raft`. It follows the [Raft paper](https://raft.github.io/raft.pdf), and also uses pre-vote, check-quorum and ReadIndex from Diego Ongaro's dissertation.

## Terms and elections

Time is divided into numbered **terms**, each with at most one leader. The leader sends heartbeats every 100 ms. A follower that hears nothing for 500 ms to 1 s tries to become leader. The random wait makes it unlikely that two nodes try at the same moment.

A node votes at most once per term, and saves its vote to disk before sending it. Winning takes a majority, and any two majorities share a node, so two leaders in one term are impossible.

A node also refuses to vote for a candidate whose log is behind its own. An entry on a majority of nodes will therefore always be in the next leader's log.

**Pre-vote:** before starting a new term, a node asks whether it could win. Without this, a node returning from a network split would force an unnecessary election.

**Check-quorum:** a leader that has not heard from a majority for one election timeout steps down, so its clients stop waiting for it.

## Replicating the log

Each append message names the entry just before the new ones by index and term. A follower accepts only if it has that same entry. By induction, two logs that agree at one position agree on everything before it.

If the follower's log differs, it replies with a hint. The leader backs up by a whole term at a time instead of one entry at a time, then overwrites the difference. Only uncommitted entries can ever be overwritten.

## When is an entry committed?

An entry is committed when a majority has it **on disk**, the leader's own disk included, **and** it is from the leader's current term.

The second condition is easy to miss. An entry from an earlier term can sit on a majority and still be overwritten by a later leader (figure 8 in the paper). So a new leader first appends an empty entry of its own term. Once that is committed, everything before it is too.

`TestOldTermEntryIsNotCommittedByCounting` in `internal/raft/raft_test.go` checks this rule directly.

## Order of work

`Node.Ready` returns a list of jobs, and `Replica.Process` must do them in this order:

1. Save the term, the vote and new entries, and flush them.
2. Send messages.
3. Apply committed entries.
4. Answer reads.

If messages went out before the flush, a node could promise a vote or an entry, crash, and forget it. Two leaders or a lost write could follow.

## Reads without stale data

A leader might have been replaced without knowing it yet. Before a read, `Node.ReadIndex` does three things:

1. It notes the current commit index. A new leader first waits for its own empty entry to commit, because until then it may not know the true commit index.
2. It sends heartbeats and waits for a majority to reply. That proves no newer leader existed when the read arrived.
3. It waits until the commit index from step 1 has been applied.

Another method trusts a time-based lease and skips the heartbeats. That is faster, but it returns stale data if clocks drift too far. This project never relies on clocks for correctness.

## Snapshots

The log cannot grow forever. Each node deletes old entries once they are applied, but always keeps at least the last 10,000 so that slow followers can catch up. A follower that needs older entries gets a full copy of the data instead.

The snapshot is sent as one message and held in memory, which limits the practical size of the database.

## Not implemented

- Changing the membership of a running cluster
- Handing over leadership on purpose
- Reads from followers
