# Progress

## Phases
- [x] 0 Setup
- [x] 1 Storage engine
- [x] 2 Raft and simulator
- [x] 3 Transactions
- [x] 4 SQL
- [x] 5 Real cluster
- [x] 6 Chaos and benchmarks
- [x] 7 Browser demo
- [x] 8 Publish

**Current task:** none. v0.1.0 is released.
**Next step:** see the five feature ideas in [docs/STUDY_GUIDE.md](docs/STUDY_GUIDE.md#five-features-to-add-yourself).

## Known bugs
None known. Known limits are in the [README](README.md#limitations).

## Needs owner
Nothing is blocking. Two optional things:
- Add the demo link to the repository's "About" box on GitHub.
- Read [docs/STUDY_GUIDE.md](docs/STUDY_GUIDE.md) before showing this in an interview.

## Morning report

**What works:** everything in the brief. Three real nodes replicate SQL transactions, survive the loss of a leader and a restart of all nodes, and refuse to answer without a majority.

**Links**
- Demo: https://diptyajeet.github.io/tiny-distributed-db/
- Release: https://github.com/Diptyajeet/tiny-distributed-db/releases/tag/v0.1.0
- Image: `ghcr.io/diptyajeet/tiny-distributed-db:v0.1.0` (amd64 and arm64, can be pulled without logging in)
- CI: https://github.com/Diptyajeet/tiny-distributed-db/actions

**Tests:** 65 test and fuzz functions, with no failures. The race detector passes on every package.

**Simulator seeds on the released code, with no failures**

| Workload | On the laptop | In the long GitHub workflow |
|---|---:|---:|
| Mixed SQL, crashes and network splits | 10,000 | 5,000 |
| Raft | 20,000 | 40,000 |
| Bank transfers | 5,000 | 5,000 |

**Checked after publishing**
- The live demo plays all three tours in headless Chrome with no console errors, also at phone width.
- A fresh clone builds and passes all tests, and Docker Compose starts, using only the README.
- All six downloads match their checksums. The Windows amd64 build and the amd64 image were run. The Linux archives and all macOS and arm64 builds were compiled but not run.

**Bugs found and fixed on the last day**
- A committed transaction could run twice when a client retried `COMMIT` during a leader change. Found by seed 841.
- A repeated `COMMIT` without a session was told that starting over was safe, although it may have committed.
- A transaction could stay open forever if its client disappeared at the wrong moment, which blocked cleanup.
- A web page could reach a local node by pointing its own host name at it.
