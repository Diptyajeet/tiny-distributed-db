# Decisions

Each entry: what, why, alternatives.

## 1. Repository created public
**What:** the GitHub repo is public. **Why:** the owner approved it, and Pages on a free plan needs it. **Alternatives:** private, without a live demo.

## 2. Go 1.27, standard library first
**What:** the current stable Go release, with the Prometheus client as the only planned dependency. **Why:** the storage engine, Raft and SQL are the point of the project. **Alternatives:** Pebble, etcd/raft and a SQL parser library, all ruled out by the brief.
