# Benchmarks

Measured on 24 December 2026. These numbers describe one laptop running everything at once: three nodes, the clients and the operating system share one CPU and one disk, and the "network" is loopback. They are useful for comparing versions of tinydb with each other, not for comparing tinydb with other databases.

**Hardware:** Intel Core Ultra 5 125H (18 logical CPUs), 16 GB RAM, NVMe SSD, Windows 11 Home, Go 1.27.5.

**Durability is on.** A write is acknowledged only after a majority of nodes has flushed it to disk.

## Throughput and latency

| Workload | Clients | Operations/s | p50 | p95 | p99 | max |
|---|---:|---:|---:|---:|---:|---:|
| Write: one-row `INSERT` | 1 | 584 | 1.63 ms | 2.26 ms | 3.31 ms | 50.67 ms |
| Write | 32 | 4,654 | 6.28 ms | 11.55 ms | 15.1 ms | 26.85 ms |
| Read: `SELECT` by primary key | 1 | 1,557 | 0.54 ms | 1.12 ms | 1.69 ms | 12.84 ms |
| Read | 32 | 15,849 | 1.58 ms | 4.85 ms | 8.3 ms | 37.11 ms |
| Transaction: `BEGIN`, two `UPDATE`s, `COMMIT` | 1 | 246 | 3.78 ms | 5.44 ms | 9.8 ms | 87.25 ms |
| Transaction | 32 | 1,647 | 13.48 ms | 38.43 ms | 85.9 ms | 1,375.82 ms |

With 32 clients there were 1,196 retries across 18,350 transactions, because two transfers sometimes pick the same row out of 1,000. Latency includes those retries, which explains the long tail. The transaction run also checks at the end that no money appeared or vanished.

**Why these shapes?**
- Going from 1 to 32 clients multiplies write throughput by 8 because one disk flush and one round of messages carry many waiting writes.
- Reads need a round of heartbeats to prove the leader still leads, but no disk flush. Waiting reads share a round.
- A transaction makes four HTTP requests, and only the last one writes to the log.

**To reproduce**, build, start each node in its own terminal, then run the benchmark:

```
go build -o bin/ ./cmd/tinydb
./bin/tinydb start -config deploy/cluster.json -id 1 -data data/1
./bin/tinydb start -config deploy/cluster.json -id 2 -data data/2
./bin/tinydb start -config deploy/cluster.json -id 3 -data data/3
./bin/tinydb bench -mode write -clients 32 -duration 10s
```

Change `-mode` to `read` or `txn`, and `-clients` to 1. Each row is a single 10-second run, so expect some variation.

## Recovery time

Processes are killed, not asked to stop.

| Event | Runs | Min | Median | Max |
|---|---:|---:|---:|---:|
| Leader killed, until the next write succeeds | 15 | 471 ms | 677 ms | 864 ms |
| All three nodes killed and restarted, until a read succeeds, 10,000 rows | 7 | 595 ms | 849 ms | 862 ms |
| The same with 100,000 rows | 7 | 633 ms | 858 ms | 951 ms |

Most of this time is the election timeout: followers wait 500 ms to 1 s without a heartbeat before they stand for election. Restart time barely depends on the table size, because a node replays only the write-ahead log that has not yet been flushed to sorted files.

```
go test ./cmd/tinydb -run TestMeasureRecovery -measure -v
```
