package server

import (
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// metrics are exposed in the Prometheus text format. The format is simple
// enough that a client library would be this project's only dependency.
type metrics struct {
	leaderChanges, electionsWon atomic.Uint64

	mu       sync.Mutex
	latency  map[string]*histogram // by kind of statement
	outcomes map[string]uint64     // by error code, "ok" for success
}

var buckets = []float64{.0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10}

type histogram struct {
	counts []uint64
	sum    float64
	n      uint64
}

func newMetrics() *metrics {
	return &metrics{latency: map[string]*histogram{}, outcomes: map[string]uint64{}}
}

func (m *metrics) observe(kind, code string, d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	h := m.latency[kind]
	if h == nil {
		h = &histogram{counts: make([]uint64, len(buckets))}
		m.latency[kind] = h
	}
	s := d.Seconds()
	if i, _ := slices.BinarySearch(buckets, s); i < len(buckets) {
		h.counts[i]++
	}
	h.sum += s
	h.n++
	m.outcomes[code]++
}

func sortedKeys[V any](m map[string]V) []string {
	var ks []string
	for k := range m {
		ks = append(ks, k)
	}
	slices.Sort(ks)
	return ks
}

func (n *Node) writeMetrics(w io.Writer) {
	s := n.Status()
	d := n.eng.R.DB().Stats()
	metric := func(name, typ, help string, v any) {
		fmt.Fprintf(w, "# HELP tinydb_%s %s\n# TYPE tinydb_%s %s\ntinydb_%s %v\n", name, help, name, typ, name, v)
	}
	leads := 0
	if s.Role == raftLeader {
		leads = 1
	}
	metric("raft_term", "gauge", "Current Raft term.", s.Term)
	metric("raft_is_leader", "gauge", "1 if this node is the leader.", leads)
	metric("raft_leader_id", "gauge", "ID of the leader this node follows, 0 if none.", s.Leader)
	metric("raft_commit_index", "gauge", "Highest log index known to be committed.", s.Commit)
	metric("raft_applied_index", "gauge", "Highest log index applied to the state machine.", s.Applied)
	metric("raft_last_index", "gauge", "Highest log index stored.", s.LastLog)
	metric("raft_elections_won_total", "counter", "Elections this node has won.", n.metrics.electionsWon.Load())
	metric("raft_leader_changes_total", "counter", "Times this node saw a new leader.", n.metrics.leaderChanges.Load())
	metric("open_transactions", "gauge", "Transactions open on this node.", s.Transactions)
	metric("storage_flushes_total", "counter", "Memtables written to disk.", d.Flushes)
	metric("storage_compactions_total", "counter", "Compactions completed.", d.Compactions)
	metric("storage_compacted_bytes_total", "counter", "Bytes written by compactions.", d.CompactedBytes)
	metric("storage_sstables", "gauge", "Live SSTables.", d.Tables)
	metric("storage_sstable_bytes", "gauge", "Total size of live SSTables.", d.Bytes)

	n.metrics.mu.Lock()
	defer n.metrics.mu.Unlock()
	fmt.Fprint(w, "# HELP tinydb_request_seconds Time to answer SQL requests on the leader.\n# TYPE tinydb_request_seconds histogram\n")
	for _, k := range sortedKeys(n.metrics.latency) {
		h := n.metrics.latency[k]
		sum := uint64(0)
		for i, b := range buckets {
			sum += h.counts[i]
			fmt.Fprintf(w, "tinydb_request_seconds_bucket{kind=%q,le=\"%g\"} %d\n", k, b, sum)
		}
		fmt.Fprintf(w, "tinydb_request_seconds_bucket{kind=%q,le=\"+Inf\"} %d\n", k, h.n)
		fmt.Fprintf(w, "tinydb_request_seconds_sum{kind=%q} %g\ntinydb_request_seconds_count{kind=%q} %d\n", k, h.sum, k, h.n)
	}
	fmt.Fprint(w, "# HELP tinydb_requests_total SQL requests by outcome.\n# TYPE tinydb_requests_total counter\n")
	for _, k := range sortedKeys(n.metrics.outcomes) {
		fmt.Fprintf(w, "tinydb_requests_total{code=%q} %d\n", k, n.metrics.outcomes[k])
	}
}
