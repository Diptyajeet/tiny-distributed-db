# tiny-distributed-db

A small distributed SQL database, written from scratch in Go with only the standard library. Three or five nodes keep the same data, agree on every change through Raft, and keep working when a minority of them fails.

**[Try it in your browser](https://diptyajeet.github.io/tiny-distributed-db/)**: a simulated five-node cluster runs the same Go code, compiled to WebAssembly. Kill the leader, split the network and watch what happens to your data.

[![CI](https://github.com/Diptyajeet/tiny-distributed-db/actions/workflows/ci.yml/badge.svg)](https://github.com/Diptyajeet/tiny-distributed-db/actions/workflows/ci.yml)

This is a learning project. **Do not use it in production**: see [what is missing](#limitations).

## How it fits together

```mermaid
flowchart TB
  C["Client: tinydb sql, Go client or HTTP"] -->|"SQL over HTTP"| L
  subgraph L["Leader"]
    direction TB
    Q["SQL: parse, plan, run"] --> T["Transactions: MVCC snapshot isolation"]
    T --> R["Raft: replicate and commit"]
    R --> S["Storage: write-ahead log and LSM tree"]
  end
  R <-->|"log entries, votes, heartbeats"| F1["Follower"]
  R <-->|"log entries, votes, heartbeats"| F2["Follower"]
```

| Layer | Package | What it does |
|---|---|---|
| Storage | [`internal/storage`](internal/storage) | Write-ahead log, memtable, sorted files with bloom filters, compaction |
| Consensus | [`internal/raft`](internal/raft) | Elections, log replication, linearizable reads, snapshots |
| Transactions | [`internal/mvcc`](internal/mvcc), [`internal/engine`](internal/engine) | Versioned keys, conflict detection, exactly-once retries |
| SQL | [`internal/sql`](internal/sql) | Parser, planner, joins, aggregates, secondary indexes |
| Server | [`internal/server`](internal/server) | TCP between nodes, HTTP for clients, metrics |
| Simulator | [`internal/sim`](internal/sim) | A whole cluster on a virtual clock, with crashes and network faults |

## Quick start

Ready-made programs for Linux, macOS and Windows are on the [releases page](https://github.com/Diptyajeet/tiny-distributed-db/releases). To build it yourself, read on.

You need [Go](https://go.dev/dl/) 1.27.5 or later. On Windows, run these in Git Bash.

```sh
git clone https://github.com/Diptyajeet/tiny-distributed-db
cd tiny-distributed-db
go build -o bin/ ./cmd/tinydb
```

Start three nodes, each in its own terminal:

```sh
./bin/tinydb start -config deploy/cluster.json -id 1
```
```sh
./bin/tinydb start -config deploy/cluster.json -id 2
```
```sh
./bin/tinydb start -config deploy/cluster.json -id 3
```

Then use the database from a fourth:

```sh
./bin/tinydb status
./bin/tinydb sql -c "CREATE TABLE users (id INT PRIMARY KEY, name TEXT)"
./bin/tinydb sql -c "INSERT INTO users VALUES (1, 'Ada'), (2, 'Grace')"
./bin/tinydb sql -c "SELECT * FROM users ORDER BY id"
```

`./bin/tinydb sql` without `-c` opens a shell with `BEGIN`, `COMMIT` and `ROLLBACK`. Stop the leader with Ctrl+C and run a query again: another node takes over in about a second.

### With Docker

This starts three nodes, Prometheus and Grafana. The dashboard is at http://127.0.0.1:3000.

```sh
docker compose -f deploy/docker-compose.yml up -d --build
docker compose -f deploy/docker-compose.yml down -v
```

The second command stops everything and deletes the data.

## What it guarantees

These hold while a majority of nodes can talk to each other and their disks keep what was flushed.

- **Acknowledged writes survive.** A write is confirmed only after a majority has flushed it to disk. It outlives the crash of any minority, and a restart of every node.
- **One leader per term, and committed entries never change.**
- **Single statements are linearizable.** Each acts as if it ran at one instant between its request and its answer, and reads never return stale data.
- **Transactions have snapshot isolation.** Of two transactions that change the same row, the first to commit wins. The other gets a retryable `conflict` error.
- **Retries are safe.** A client that repeats a write with the same session and sequence number never applies it twice.
- **A minority refuses to answer.** A node that cannot reach a majority returns an error, not old data.

Snapshot isolation allows **write skew**: two transactions can each read what the other changes, and both commit. [docs/TRANSACTIONS.md](docs/TRANSACTIONS.md) has an example and a way around it.

## How it is tested

The simulator runs a whole cluster in one goroutine. Every delay, crash and lost message comes from one seed, so any failure can be replayed exactly:

```sh
go test ./internal/sim -run '^TestChaosSeeds$' -seed=841 -nodes=3
```

Each run mixes SQL transactions, schema changes, crashes in the middle of disk writes, and network splits. It then checks that no money was created or lost, that the register operations are linearizable, that every index matches its table, and that all nodes hold identical data. Seed 841 found a real bug, in which a committed transfer ran twice; [docs/TESTING.md](docs/TESTING.md) tells that story.

```sh
go test ./...
go test ./internal/sim -run '^TestChaosSeeds$' -seeds 5000
```

`make demo` builds the browser demo into `web/`, and `node test/browser/demo.mjs` plays it in a headless Chrome or Edge.

## Benchmarks

Three nodes and the clients on one laptop (Intel Core Ultra 5 125H, NVMe SSD, Windows 11), with every write flushed to disk:

| Workload | 1 client | 32 clients | p99 with 32 clients |
|---|---:|---:|---:|
| One-row `INSERT` | 584/s | 4,654/s | 15 ms |
| `SELECT` by primary key | 1,557/s | 15,849/s | 8 ms |
| Two-row transaction | 246/s | 1,647/s | 86 ms |

After the leader is killed, writes resume in a median of 677 ms. Commands, full results and caveats are in [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

## Limitations

- **No authentication or encryption.** Anyone who can reach a node can read and change everything. The sample setups listen on 127.0.0.1 only.
- **Fixed membership.** Nodes cannot be added to or removed from a running cluster.
- **One Raft group.** All data is on every node and one leader handles every request, so more nodes make the cluster safer, not faster.
- **Memory bounds.** Query results, sorts, groups, a transaction's writes (up to 16 MiB) and whole-database snapshots are held in memory.
- **No backup tool, online schema change or `ALTER TABLE`.**
- **Damage to the newest log file looks like an unfinished write.** Checksums catch the damage, but the node drops the rest of that log instead of refusing to start. See [docs/STORAGE.md](docs/STORAGE.md).
- **SQL is a subset**: no subqueries, views, foreign keys or `DISTINCT`. [docs/SQL.md](docs/SQL.md) lists what works.

## Documentation

- [Architecture](docs/ARCHITECTURE.md): the path of one write and one read
- [Storage](docs/STORAGE.md), [Raft](docs/RAFT.md), [Transactions](docs/TRANSACTIONS.md), [SQL](docs/SQL.md)
- [Testing](docs/TESTING.md): the simulator, and bugs it found
- [Study guide](docs/STUDY_GUIDE.md): reading order, interview questions and ideas for new features
- [Decisions](docs/DECISIONS.md): what was chosen, why, and the alternatives

## License

[MIT](LICENSE)
