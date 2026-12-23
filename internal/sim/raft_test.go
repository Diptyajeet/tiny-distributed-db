package sim

import (
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"math/rand"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Diptyajeet/tiny-distributed-db/internal/raft"
	"github.com/Diptyajeet/tiny-distributed-db/internal/replica"
	"github.com/Diptyajeet/tiny-distributed-db/internal/storage"
)

var (
	seedFlag  = flag.Int64("seed", 0, "replay a single seed")
	nodesFlag = flag.Int("nodes", 3, "cluster size for -seed")
	seedsFlag = flag.Int("seeds", 200, "seeds to run per simulation test")
	startFlag = flag.Int64("start", 1, "first seed")
)

// runSeeds runs many seeds in parallel, alternating 3 and 5 nodes.
func runSeeds(t *testing.T, run func(seed int64, nodes int) *Cluster) {
	t.Helper()
	report := func(seed int64, nodes int, c *Cluster) {
		t.Errorf("seed %d, %d nodes: %v\n\nlast events:\n%s\n\nreplay with:\n  go test ./internal/sim -run '^%s$' -seed=%d -nodes=%d",
			seed, nodes, c.Err, strings.Join(c.Trace[max(0, len(c.Trace)-40):], "\n"), t.Name(), seed, nodes)
	}
	if *seedFlag != 0 {
		if c := run(*seedFlag, *nodesFlag); c.Err != nil {
			report(*seedFlag, *nodesFlag, c)
		}
		return
	}
	var next, failed atomic.Int64
	var mu sync.Mutex
	var wg sync.WaitGroup
	for range runtime.GOMAXPROCS(0) {
		wg.Go(func() {
			for failed.Load() < 3 {
				i := next.Add(1) - 1
				if i >= int64(*seedsFlag) {
					return
				}
				seed, nodes := *startFlag+i, 3+2*int(i%2)
				if c := run(seed, nodes); c.Err != nil {
					failed.Add(1)
					mu.Lock()
					report(seed, nodes, c)
					mu.Unlock()
				}
			}
		})
	}
	wg.Wait()
}

// listSM records each command it applies, and counts repeats.
type listSM struct{ db *storage.DB }

func (s listSM) Restored() error { return nil }

func (s listSM) Apply(index uint64, data []byte, b *storage.Batch) (any, error) {
	key := append([]byte{replica.DataPrefix}, data...)
	n := byte(1)
	if v, err := s.db.Get(key); err == nil {
		n = v[0] + 1
	} else if !errors.Is(err, storage.ErrNotFound) {
		return nil, err
	}
	b.Put(key, []byte{n})
	return n, nil
}

func raftRun(seed int64, nodes int) *Cluster {
	setup := rand.New(rand.NewSource(^seed))
	c := New(Config{Seed: seed, Nodes: nodes, Net: RandomNetwork(setup), KeepEntries: uint64(5 + setup.Intn(60)),
		NewSM: func(db *storage.DB) (replica.StateMachine, error) { return listSM{db}, nil }})

	type waiter struct {
		node  uint64
		index uint64
		term  uint64
		id    uint64
	}
	var waiting []waiter
	acked := map[uint64]uint64{} // command -> index
	var maxAcked, nextID uint64
	reads := map[uint64]uint64{} // read ID -> highest acknowledged index when it began
	served := 0

	c.OnApplied = func(n *Node, a replica.Applied) {
		keep := waiting[:0]
		for _, w := range waiting {
			if w.node == n.ID && w.index == a.Index {
				if w.term == a.Term {
					acked[w.id] = a.Index
					maxAcked = max(maxAcked, a.Index)
				}
				continue
			}
			keep = append(keep, w)
		}
		waiting = keep
	}
	c.OnRead = func(n *Node, id uint64) {
		served++
		if n.R.Applied() < reads[id] {
			c.Fail("stale read: node %d served at %d, but %d was acknowledged before the read began", n.ID, n.R.Applied(), reads[id])
		}
	}
	c.OnCrash = func(n *Node) {
		keep := waiting[:0]
		for _, w := range waiting {
			if w.node != n.ID {
				keep = append(keep, w)
			}
		}
		waiting = keep
	}
	const faults = 8 * time.Second
	var client func()
	client = func() {
		// Ask every node, including deposed leaders that do not know it yet.
		n := c.Nodes[c.Rand.Intn(len(c.Nodes))]
		if n.Up() {
			for range 1 + c.Rand.Intn(3) {
				nextID++
				if c.Rand.Intn(4) == 0 {
					reads[nextID] = maxAcked
					_ = n.R.ReadIndex(nextID)
				} else if i, term, err := n.R.Propose(binary.BigEndian.AppendUint64(nil, nextID)); err == nil {
					waiting = append(waiting, waiter{n.ID, i, term, nextID})
				}
			}
			c.Process(n)
		}
		if c.now < faults {
			c.After(time.Duration(1+c.Rand.Intn(40))*time.Millisecond, client)
		}
	}
	c.After(0, client)
	c.Nemesis(faults)
	c.Run(faults + time.Second)
	if c.Err != nil {
		return c
	}
	c.Recover()
	c.CheckConverged(20 * time.Second)
	if c.Err != nil {
		return c
	}
	for id := range acked {
		for _, n := range c.Nodes {
			if v, err := n.R.DB().Get(binary.BigEndian.AppendUint64([]byte{replica.DataPrefix}, id)); err != nil || v[0] != 1 {
				c.Fail("acknowledged command %d on node %d: %v %v", id, n.ID, v, err)
			}
		}
	}
	// The cluster must still make progress.
	l := c.Leader()
	i, _, err := l.R.Propose(binary.BigEndian.AppendUint64(nil, nextID+1))
	if err != nil {
		c.Fail("final proposal: %v", err)
	}
	c.Process(l)
	if !c.RunUntil(5*time.Second, func() bool { return c.Committed() >= i }) {
		c.Fail("liveness: final proposal did not commit")
	}
	stats.acked.Add(int64(len(acked)))
	stats.reads.Add(int64(served))
	stats.terms.Add(int64(l.R.Status().Term))
	return c
}

var stats struct{ acked, reads, terms, snaps atomic.Int64 }

func TestRaftSeeds(t *testing.T) {
	runSeeds(t, raftRun)
	t.Logf("%d acknowledged writes, %d reads, %d terms", stats.acked.Load(), stats.reads.Load(), stats.terms.Load())
}

// A run must depend on nothing but its seed, or replaying one is useless.
func TestSimulationIsDeterministic(t *testing.T) {
	for seed := int64(1); seed <= 5; seed++ {
		a, b := raftRun(seed, 5), raftRun(seed, 5)
		if a.seq != b.seq || a.Committed() != b.Committed() || strings.Join(a.Trace, "\n") != strings.Join(b.Trace, "\n") {
			t.Fatalf("seed %d differs between runs", seed)
		}
	}
}

func calm(nodes int, keep uint64) *Cluster {
	return New(Config{Seed: 1, Nodes: nodes, KeepEntries: keep, Net: Network{MinDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond},
		NewSM: func(db *storage.DB) (replica.StateMachine, error) { return listSM{db}, nil }})
}

func (c *Cluster) propose(t *testing.T, count int) {
	t.Helper()
	if !c.RunUntil(5*time.Second, func() bool { return c.Leader() != nil }) {
		t.Fatalf("no leader: %v", c.Err)
	}
	l := c.Leader()
	var last uint64
	for i := range count {
		var err error
		if last, _, err = l.R.Propose([]byte(fmt.Sprint(c.seq, "-", i))); err != nil {
			t.Fatal(err)
		}
	}
	c.Process(l)
	if !c.RunUntil(5*time.Second, func() bool { return c.Committed() >= last }) {
		t.Fatalf("proposals did not commit: %v", c.Err)
	}
}

func TestLaggingNodeCatchesUpBySnapshot(t *testing.T) {
	c := calm(3, 10)
	snaps := 0
	c.OnSend = func(m raft.Message, _ time.Duration) {
		if m.Type == raft.MsgSnap {
			snaps++
		}
	}
	c.propose(t, 5)
	lag := c.Nodes[c.Leader().ID%3]
	c.Crash(lag)
	for range 10 {
		c.propose(t, 20)
	}
	c.Restart(lag)
	c.CheckConverged(5 * time.Second)
	if c.Err != nil {
		t.Fatal(c.Err)
	}
	if snaps == 0 {
		t.Fatal("the node caught up without a snapshot, so this test proves nothing")
	}
}

func TestMinorityLeaderStepsDown(t *testing.T) {
	c := calm(5, 100)
	c.propose(t, 3)
	old := c.Leader()
	mate := old.ID%5 + 1
	var rest []uint64
	for _, n := range c.Nodes {
		if n != old && n.ID != mate {
			rest = append(rest, n.ID)
		}
	}
	c.Partition([]uint64{old.ID, mate}, rest)
	before := c.Committed()
	if _, _, err := old.R.Propose([]byte("lost")); err != nil {
		t.Fatal(err)
	}
	old.R.ReadIndex(1)
	c.OnRead = func(n *Node, _ uint64) { t.Errorf("node %d served a read without a quorum", n.ID) }
	c.Process(old)
	if !c.RunUntil(5*time.Second, func() bool { _, is := old.R.Leader(); return !is }) {
		t.Fatal("old leader never stepped down")
	}
	c.propose(t, 3) // the majority side carries on
	if c.Leader() == old || c.Committed() < before+3 {
		t.Fatal("majority made no progress")
	}
	c.Heal()
	c.CheckConverged(5 * time.Second)
	if c.Err != nil {
		t.Fatal(c.Err)
	}
}

// With pre-vote, a node that was cut off cannot force an election on return.
func TestReturningNodeDoesNotDisruptLeader(t *testing.T) {
	c := calm(3, 100)
	c.propose(t, 3)
	l := c.Leader()
	term := l.R.Status().Term
	away := l.ID%3 + 1
	c.Partition([]uint64{l.ID, 6 - l.ID - away}, []uint64{away})
	c.Run(3 * time.Second)
	c.Heal()
	c.Run(3 * time.Second)
	if s := l.R.Status(); s.Role != raft.Leader || s.Term != term {
		t.Fatalf("leader was disturbed: %+v", s)
	}
}

// Seeds that have failed at some point. They run forever.
func TestRegressionSeeds(t *testing.T) {
	for _, s := range []struct {
		seed  int64
		nodes int
	}{
		// Exposed a checker that confused stale uncommitted entries with
		// overwritten committed ones.
		{19, 3}, {20, 5}, {23, 3},
	} {
		if c := raftRun(s.seed, s.nodes); c.Err != nil {
			t.Errorf("seed %d, %d nodes: %v", s.seed, s.nodes, c.Err)
		}
	}
}
