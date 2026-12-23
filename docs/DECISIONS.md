# Decisions

Each entry: what, why, alternatives.

## 1. Repository created public
**What:** the GitHub repo is public. **Why:** the owner approved it, and Pages on a free plan needs it. **Alternatives:** private, without a live demo.

## 2. Go 1.27, standard library first
**What:** the current stable Go release, with the Prometheus client as the only planned dependency. **Why:** the storage engine, Raft and SQL are the point of the project. **Alternatives:** Pebble, etcd/raft and a SQL parser library, all ruled out by the brief.

## 3. Manifest is rewritten whole
**What:** each change to the table set writes a new manifest, syncs it and renames it into place. **Why:** one atomic rename is far easier to get right than an append-only edit log, and the table count is small. **Alternatives:** LevelDB-style version edits, which pay off only with many thousands of tables.

## 4. Recovery flushes the WAL into a table
**What:** `Open` replays the log, writes the result to a table and starts a fresh log. **Why:** the engine never appends after a torn tail. **Alternatives:** truncate and continue the old log.

## 5. A failed fsync is fatal
**What:** after any failed write or sync the database refuses reads and writes until reopened. **Why:** the kernel may discard dirty pages after a failed fsync, so a later success proves nothing. **Alternatives:** retry, which can lose data silently.
