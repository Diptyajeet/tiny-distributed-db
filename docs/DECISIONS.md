# Decisions

Each entry: what, why, alternatives.

## 1. Repository created public
**What:** the GitHub repo is public. **Why:** the owner approved it, and Pages on a free plan needs it. **Alternatives:** private, without a live demo.

## 2. Go 1.27, standard library first
**What:** the current stable Go release, with no third-party modules. **Why:** the storage engine, Raft and SQL are the point of the project. **Alternatives:** Pebble, etcd/raft and a SQL parser library, all ruled out by the brief.

## 3. Manifest is rewritten whole
**What:** each change to the table set writes a new manifest, syncs it and renames it into place. **Why:** one atomic rename is far easier to get right than an append-only edit log, and the table count is small. **Alternatives:** LevelDB-style version edits, which pay off only with many thousands of tables.

## 4. Recovery flushes the WAL into a table
**What:** `Open` replays the log, writes the result to a table and starts a fresh log. **Why:** the engine never appends after a torn tail. **Alternatives:** truncate and continue the old log.

## 5. A failed fsync is fatal
**What:** after any failed write or sync the database refuses reads and writes until reopened. **Why:** the kernel may discard dirty pages after a failed fsync, so a later success proves nothing. **Alternatives:** retry, which can lose data silently.

## 6. One storage engine per node for both the Raft log and the data
**What:** log entries, vote, applied index and table data are key ranges in a single LSM tree. **Why:** one WAL orders everything, so applying a command and advancing the applied index is one atomic batch and needs no extra fsync. **Alternatives:** a separate Raft log file, which is faster but needs careful cross-file recovery.

## 7. `internal/replica` drives Raft for both server and simulator
**What:** the code that persists, sends and applies is shared, not just the Raft core. **Why:** ordering bugs live in this layer, so the simulator must exercise it. **Alternatives:** separate loops in the server and simulator.

## 8. Snapshots are sent whole
**What:** a snapshot is one message holding all data, installed as one batch. **Why:** atomic and simple. **Alternatives:** chunked transfer, needed for data that does not fit in memory. Listed as a limitation.

## 9. Clients register sessions explicitly
**What:** a client asks for a session ID, then numbers its writes. Results are stored in replicated state, at most 10,000 sessions, oldest dropped first. **Why:** a retry after eviction gets an error instead of being applied twice. **Alternatives:** client-chosen IDs, where an evicted client is indistinguishable from a new one.

## 10. Single statements validate what they read
**What:** an autocommit write also fails if any key or range it read has changed, and is then retried automatically. **Why:** the statement takes effect at one point in the log, which makes it linearizable even when it reads many rows. Explicit transactions keep plain snapshot isolation. **Alternatives:** snapshot isolation for both, which allows anomalies between single statements.

## 11. An uncertain COMMIT is resolved through the log
**What:** a retried `COMMIT` for a transaction this leader does not know proposes a probe instead of reading state. **Why:** the first attempt may still be in the log. A read could finish before it and wrongly report an abort. Found in review, now covered by `TestRetriedCommitIsNotFalselyAborted`. A probe that is itself overwritten by a new leader proves nothing, so it answers "unknown" and the client asks again. The first version said "aborted", and chaos seed 841 showed a client running a committed transfer twice. **Alternatives:** wait for all pending entries first.

## 12. Every table needs a PRIMARY KEY
**What:** `CREATE TABLE` without one is an error. **Why:** hidden row IDs need a shared counter, which would make every pair of concurrent inserts conflict. **Alternatives:** random hidden IDs.

## 13. The planner is rule based, and conditions are always rechecked
**What:** a unique lookup beats an equality prefix, which beats a range, which beats a full scan. Each row is still tested against the whole condition. **Why:** there are no table statistics, and rechecking means a planner mistake can cost speed but not correctness. **Alternatives:** a cost-based planner with statistics.

## 14. DDL conflicts with concurrent writes to the table
**What:** `CREATE INDEX` and `DROP TABLE` fail with a retryable conflict if any row changed since they started, and writers fail if the table definition changed. **Why:** otherwise a new index could miss a row. **Alternatives:** online index builds in several steps.

## 15. Metrics are written by hand in the Prometheus text format
**What:** about 100 lines of standard library code. **Why:** it keeps the project free of dependencies. **Alternatives:** the official client, which the brief allowed.

## 16. The API accepts only `application/json`
**What:** other content types get HTTP 415. **Why:** there is no authentication, and without this check any web page could make a visitor's browser send SQL to a node on localhost. **Alternatives:** tokens, planned as future work.

## 17. Requests with an `Origin` header are refused
**What:** the API answers them with HTTP 403. **Why:** a web page can point its own host name at 127.0.0.1, which gets around the content type check in entry 16. Browsers always add this header to a POST, and other clients do not. **Alternatives:** checking the `Host` header against a list, which needs configuration.

## 18. The demo logic is Go, tested without a browser
**What:** sessions, guided tours and replay live in `internal/demo`, and `web/app.js` only draws. **Why:** the tours can be tested on hundreds of seeds with `go test`, and the page cannot drift from what the database does. **Alternatives:** tours scripted in JavaScript.

## 19. The browser test has no dependencies
**What:** `test/browser/demo.mjs` drives Chrome through its DevTools protocol, using only what Node includes. **Why:** it keeps the project free of packages. **Alternatives:** Playwright, which is more robust but downloads its own browsers.
