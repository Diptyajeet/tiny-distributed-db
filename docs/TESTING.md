# Testing

Distributed systems fail in rare orders of events that ordinary tests almost never produce. This project therefore spends most of its testing effort on a **deterministic simulator**.

## The simulator

`internal/sim` runs a whole cluster in one goroutine. Time is a number that jumps from one event to the next. The network, the disks and all randomness come from a single seed.

- **Fast:** no real waiting, so thousands of runs finish in a minute.
- **Repeatable:** the same seed always gives the same run. A failure prints the command that replays it, with the last events before it.
- **Real code:** nodes run the same Raft, transaction, SQL and storage code as the server.

It can delay, reorder, duplicate and drop messages, cut links in one or both directions, and cut a node's power at any point, even halfway through a disk write. Whatever was not flushed may then be lost or half written.

## What is checked

**After every event** (`checker.go`), with a view of all nodes that no real node has:

- At most one leader per term
- A log entry with the same index and term is the same everywhere
- Committed entries never change, and every new leader has them all
- Every node gets the same result from each command

**At the end of each run**, depending on the workload:

| Test | Workload | Must hold |
|---|---|---|
| `TestRaftSeeds` | Plain commands | Raft's safety rules, and progress once faults stop |
| `TestBankSeeds` | Transfers between accounts | The total never changes, and each confirmed transfer happened exactly once |
| `TestChaosSeeds` | SQL transactions, registers, schema changes and cleanup, all at once | Balances match the ledger, indexes match their tables, register histories are linearizable, and all nodes hold identical data |

**Linearizability** (`linear.go`): each operation must appear to happen at one instant between its call and its return. The checker searches for an order of the operations that explains every result. If none exists, some client saw something impossible, such as a stale read.

## Running it

```sh
go test ./...
go test ./internal/sim -run '^TestChaosSeeds$' -seeds 5000
go test ./internal/sim -run '^TestChaosSeeds$' -seed=841 -nodes=3
go test -race ./...
```

The second command runs 5,000 seeds, and the third replays one. The last one needs a C compiler. CI runs all tests, the race detector and 1,000 extra mixed seeds on every push, and 50,000 new seeds every night.

## Other tests

- **Storage** loses power at more than a thousand different points, and every acknowledged write must survive.
- **Real processes** (`cmd/tinydb/main_test.go`): three nodes with real disks and sockets. The leader is killed during writes, then all nodes are, and every confirmed write must be there exactly once.
- **SQL** compares results with files in `internal/sql/testdata`, and indexed queries with full scans.
- **Fuzzing** feeds random input to the parser, the key encoding and the command decoder.
- **The browser demo** is played through in a headless browser.

## Testing the tests

A test that cannot fail proves nothing. During development, bugs were put into copies of the code on purpose, such as "skip this flush", "commit after counting an old term" or "skip the read check". Most were caught by random seeds. Those that were not got a directed test, for example `TestOldTermEntryIsNotCommittedByCounting` and `TestSingleStatementsHaveNoWriteSkew`.

One was left: a leader counting its own unflushed entry towards a majority. It changes nothing here, because the replica always flushes before it asks for the count. A unit test covers the rule itself.

## Bugs it found

**A committed transfer that ran twice (chaos seed 841).** A client sent `COMMIT` and got no answer. It asked another node, which was about to lose its leadership. That node put the question "was this applied?" into its log, and a new leader then overwrote the question. The node reported "aborted", but it was only the *question* that had been dropped. The transfer itself had committed, and the client ran it again. Now an overwritten question is answered with "unknown", and the client keeps asking. `TestReplacedProbeIsNotAnAbort` tests exactly this, and the seed is run on every push.

**A checker that was too strict (Raft seeds 19, 20 and 23).** The test itself was wrong. It complained about an old, uncommitted entry on a node that had been cut off, which Raft allows. The seeds stayed as regression tests.

**An expression that changed meaning (parser fuzzing).** `- -0` was printed as `(- 0)`, which reads back as a different expression.

## What this does not prove

Random testing finds bugs, but cannot show that there are none. The simulated disk and network fail in the ways its author thought of. Nothing here has run for weeks under real load.
