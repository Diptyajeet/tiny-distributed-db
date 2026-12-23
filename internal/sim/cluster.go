// Package sim runs a whole cluster in one goroutine on a virtual clock. All
// randomness comes from one seed, so any run can be replayed exactly.
package sim

import (
	"container/heap"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"time"

	"github.com/Diptyajeet/tiny-distributed-db/internal/engine"
	"github.com/Diptyajeet/tiny-distributed-db/internal/raft"
	"github.com/Diptyajeet/tiny-distributed-db/internal/replica"
	"github.com/Diptyajeet/tiny-distributed-db/internal/storage"
)

const TickEvery = 10 * time.Millisecond

// Network controls message faults. Probabilities are between 0 and 1.
type Network struct {
	MinDelay, MaxDelay time.Duration
	Drop, Duplicate    float64
	// Slow is the chance that a message takes up to ten times MaxDelay, which
	// reorders it with much later traffic.
	Slow float64
}

type Config struct {
	Seed        int64
	Nodes       int
	Net         Network
	KeepEntries uint64
	// Zero means Raft's defaults.
	ElectionTicks, HeartbeatTicks int
	// NewSM builds a custom state machine. If nil, nodes run the real
	// transaction engine.
	NewSM func(*storage.DB) (replica.StateMachine, error)
	// NoChecks turns the safety checker off, for the browser demo.
	NoChecks bool
}

// Node is one simulated server.
type Node struct {
	ID    uint64
	R     *replica.Replica // nil while crashed
	E     *engine.Engine   // nil while crashed, or with a custom state machine
	fs    *storage.MemFS
	epoch int // increments at each crash, cancelling its timers
}

func (n *Node) Up() bool { return n.R != nil }

type event struct {
	at  time.Duration
	seq uint64
	fn  func()
}

type eventQueue []event

func (q eventQueue) Len() int { return len(q) }
func (q eventQueue) Less(i, j int) bool {
	return q[i].at < q[j].at || q[i].at == q[j].at && q[i].seq < q[j].seq
}
func (q eventQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *eventQueue) Push(x any)   { *q = append(*q, x.(event)) }
func (q *eventQueue) Pop() any {
	old := *q
	e := old[len(old)-1]
	old[len(old)-1] = event{}
	*q = old[:len(old)-1]
	return e
}

type Cluster struct {
	Rand  *rand.Rand
	Nodes []*Node // Nodes[i].ID == i+1
	Net   Network
	Err   error // the first safety violation or unexpected failure

	// OnApplied and OnRead report progress to whoever submitted the work.
	OnApplied func(n *Node, a replica.Applied)
	OnRead    func(n *Node, id uint64)
	// OnSend observes a message put on the wire, and OnDrop one that is lost.
	OnSend func(m raft.Message, arrives time.Duration)
	OnDrop func(m raft.Message)
	// Lose, if set, picks messages for the network to drop.
	Lose func(m raft.Message) bool
	// OnCrash is called after a node loses power.
	OnCrash func(n *Node)

	cfg   Config
	now   time.Duration
	seq   uint64
	queue eventQueue
	cut   map[[2]uint64]bool // directed links that are down
	check *checker
	Trace []string // recent events, shown when a seed fails
}

func New(cfg Config) *Cluster {
	c := &Cluster{cfg: cfg, Net: cfg.Net, Rand: rand.New(rand.NewSource(cfg.Seed)), cut: map[[2]uint64]bool{}}
	if !cfg.NoChecks {
		c.check = newChecker(c)
	}
	for i := range cfg.Nodes {
		c.Nodes = append(c.Nodes, &Node{ID: uint64(i + 1), fs: storage.NewMemFS()})
	}
	for _, n := range c.Nodes {
		c.Restart(n)
	}
	return c
}

func (c *Cluster) Now() time.Duration { return c.now }

func (c *Cluster) Logf(format string, args ...any) {
	if c.cfg.NoChecks {
		return
	}
	if len(c.Trace) >= 400 {
		c.Trace = append(c.Trace[:0], c.Trace[200:]...)
	}
	c.Trace = append(c.Trace, fmt.Sprintf("%8.3fs  ", c.now.Seconds())+fmt.Sprintf(format, args...))
}

func (c *Cluster) Fail(format string, args ...any) {
	if c.Err == nil {
		c.Err = fmt.Errorf("at %v: %s", c.now, fmt.Sprintf(format, args...))
	}
}

// After schedules fn on the virtual clock.
func (c *Cluster) After(d time.Duration, fn func()) {
	c.seq++
	heap.Push(&c.queue, event{c.now + d, c.seq, fn})
}

// Step runs the next event.
func (c *Cluster) Step() {
	e := heap.Pop(&c.queue).(event)
	c.now = e.at
	e.fn()
}

// Run executes events until the clock reaches c.Now()+d or something fails.
func (c *Cluster) Run(d time.Duration) {
	end := c.now + d
	for c.Err == nil && len(c.queue) > 0 && c.queue[0].at <= end {
		c.Step()
	}
	c.now = end
}

// RunUntil runs until ok returns true, and reports false on timeout or failure.
func (c *Cluster) RunUntil(limit time.Duration, ok func() bool) bool {
	end := c.now + limit
	for c.Err == nil && !ok() {
		if len(c.queue) == 0 || c.queue[0].at > end {
			return false
		}
		c.Step()
	}
	return c.Err == nil
}

func (c *Cluster) storageOptions(fs storage.FS) storage.Options {
	// Tiny limits make flushes and compactions happen within a short run.
	return storage.Options{FS: fs, Inline: true, MemtableBytes: 16 << 10, TableBytes: 8 << 10, BaseBytes: 64 << 10, CacheBytes: 256 << 10}
}

// Restart boots a node from whatever its disk holds.
func (c *Cluster) Restart(n *Node) {
	if n.Up() {
		return
	}
	var peers []uint64
	for i := range c.Nodes {
		peers = append(peers, uint64(i+1))
	}
	cfg := replica.Config{ID: n.ID, Peers: peers, Dir: "db", Storage: c.storageOptions(n.fs), NewSM: c.cfg.NewSM,
		Rand: c.Rand.Intn, KeepEntries: c.cfg.KeepEntries, ElectionTicks: c.cfg.ElectionTicks, HeartbeatTicks: c.cfg.HeartbeatTicks}
	if c.check != nil {
		cfg.OnReady = func(rd *raft.Ready) { c.check.ready(n, rd) }
	}
	var r *replica.Replica
	var e *engine.Engine
	var err error
	if cfg.NewSM != nil {
		r, err = replica.Open(cfg)
	} else if e, err = engine.Open(cfg); err == nil {
		r = e.R
	}
	if err != nil {
		if errors.Is(err, storage.ErrCrashed) {
			c.lostPower(n)
			return
		}
		c.Fail("node %d failed to recover: %v", n.ID, err)
		return
	}
	n.R, n.E = r, e
	c.Logf("node %d starts: term %d, last %d, applied %d", n.ID, r.Status().Term, r.Status().Last, r.Applied())
	if c.check != nil {
		c.check.restarted(n)
	}
	c.tickLater(n, time.Duration(c.Rand.Int63n(int64(TickEvery))))
}

func (c *Cluster) tickLater(n *Node, d time.Duration) {
	epoch := n.epoch
	c.After(d, func() {
		if n.epoch != epoch || !n.Up() {
			return
		}
		n.R.Tick()
		c.Process(n)
		// Clocks drift by up to 10%.
		c.tickLater(n, TickEvery*time.Duration(90+c.Rand.Intn(21))/100)
	})
}

// Crash cuts a node's power now. Unsynced writes may be lost or torn.
func (c *Cluster) Crash(n *Node) {
	if n.Up() {
		c.lostPower(n)
	}
}

// CrashDuringIO cuts power partway through one of the node's next disk
// operations, for example between writing a log entry and syncing it.
func (c *Cluster) CrashDuringIO(n *Node) {
	if n.Up() {
		n.fs.CrashAfter(1+c.Rand.Intn(6), c.Rand.Intn(200))
	}
}

func (c *Cluster) lostPower(n *Node) {
	c.Logf("node %d loses power", n.ID)
	n.R, n.E = nil, nil
	n.epoch++
	var r *rand.Rand
	if c.Rand.Intn(2) == 0 {
		r = c.Rand
	}
	n.fs = n.fs.Crash(r)
	if c.OnCrash != nil {
		c.OnCrash(n)
	}
}

// Process carries out a node's pending work. Call it after giving it input.
func (c *Cluster) Process(n *Node) {
	if !n.Up() {
		return
	}
	var out replica.Output
	var err error
	if n.E != nil {
		out.Applied, err = n.E.Process(c.send)
	} else {
		out, err = n.R.Process(c.send)
	}
	if c.check != nil {
		c.check.processed(n, out)
	}
	if c.OnApplied != nil {
		for _, a := range out.Applied {
			c.OnApplied(n, a)
		}
	}
	if err != nil {
		if errors.Is(err, storage.ErrCrashed) {
			c.lostPower(n)
		} else {
			c.Fail("node %d: %v", n.ID, err)
		}
		return
	}
	if c.OnRead != nil {
		for _, id := range out.Reads {
			c.OnRead(n, id)
		}
	}
}

func (c *Cluster) send(m raft.Message) {
	if c.check != nil {
		c.check.sent(m)
	}
	copies := 1
	if c.Net.Duplicate > 0 && c.Rand.Float64() < c.Net.Duplicate {
		copies = 2
	}
	for range copies {
		if c.cut[[2]uint64{m.From, m.To}] || c.Lose != nil && c.Lose(m) || c.Net.Drop > 0 && c.Rand.Float64() < c.Net.Drop {
			if c.OnDrop != nil {
				c.OnDrop(m)
			}
			continue
		}
		d := c.Net.MinDelay
		if spread := c.Net.MaxDelay - c.Net.MinDelay; spread > 0 {
			d += time.Duration(c.Rand.Int63n(int64(spread)))
		}
		if c.Net.Slow > 0 && c.Rand.Float64() < c.Net.Slow {
			d += time.Duration(c.Rand.Int63n(int64(10 * c.Net.MaxDelay)))
		}
		if c.OnSend != nil {
			c.OnSend(m, c.now+d)
		}
		c.After(d, func() {
			to := c.Nodes[m.To-1]
			if !to.Up() || c.cut[[2]uint64{m.From, m.To}] {
				if c.OnDrop != nil {
					c.OnDrop(m)
				}
				return
			}
			to.R.Step(m)
			c.Process(to)
		})
	}
}

// Partition allows traffic only between nodes in the same group. Nodes not
// listed are isolated.
func (c *Cluster) Partition(groups ...[]uint64) {
	c.Logf("partition %v", groups)
	clear(c.cut)
	group := map[uint64]int{}
	for i, g := range groups {
		for _, id := range g {
			group[id] = i + 1
		}
	}
	for _, a := range c.Nodes {
		for _, b := range c.Nodes {
			if a != b && (group[a.ID] == 0 || group[a.ID] != group[b.ID]) {
				c.cut[[2]uint64{a.ID, b.ID}] = true
			}
		}
	}
}

// CutLink drops traffic in one direction only.
func (c *Cluster) CutLink(from, to uint64) {
	c.Logf("cut link %d -> %d", from, to)
	c.cut[[2]uint64{from, to}] = true
}

func (c *Cluster) Heal() {
	c.Logf("network heals")
	clear(c.cut)
}

func (c *Cluster) Connected(a, b uint64) bool { return !c.cut[[2]uint64{a, b}] }

// Leader returns the live leader with the highest term, or nil. A partitioned
// old leader may also exist for a while.
func (c *Cluster) Leader() *Node {
	var best *Node
	var term uint64
	for _, n := range c.Nodes {
		if n.Up() {
			if s := n.R.Status(); s.Role == raft.Leader && s.Term > term {
				best, term = n, s.Term
			}
		}
	}
	return best
}

// Nemesis injects random crashes and network faults until the given time.
func (c *Cluster) Nemesis(until time.Duration) {
	var next func()
	next = func() {
		if c.now >= until {
			return
		}
		n := c.Nodes[c.Rand.Intn(len(c.Nodes))]
		if l := c.Leader(); l != nil && c.Rand.Intn(3) == 0 {
			n = l // leaders are the interesting target
		}
		switch c.Rand.Intn(10) {
		case 0, 1:
			c.Crash(n)
		case 2, 3:
			c.CrashDuringIO(n)
		case 4:
			var a, b []uint64
			for _, i := range c.Rand.Perm(len(c.Nodes)) {
				if id := uint64(i + 1); id == n.ID || c.Rand.Intn(2) == 0 {
					a = append(a, id)
				} else {
					b = append(b, id)
				}
			}
			slices.Sort(a)
			slices.Sort(b)
			c.Partition(a, b)
		case 5:
			if m := c.Nodes[c.Rand.Intn(len(c.Nodes))]; m != n {
				c.CutLink(n.ID, m.ID)
			}
		case 6, 7:
			c.Heal()
		case 8:
			if c.Rand.Intn(4) == 0 {
				for _, n := range c.Nodes { // the whole site loses power
					c.Crash(n)
				}
			}
		}
		for _, n := range c.Nodes {
			if !n.Up() && c.Rand.Intn(2) == 0 {
				c.Restart(n)
			}
		}
		c.After(time.Duration(20+c.Rand.Intn(600))*time.Millisecond, next)
	}
	c.After(time.Duration(c.Rand.Intn(500))*time.Millisecond, next)
}

// Recover ends all faults and restarts every node.
func (c *Cluster) Recover() {
	c.Heal()
	c.Net.Drop, c.Net.Duplicate, c.Net.Slow = 0, 0, 0
	for _, n := range c.Nodes {
		for !n.Up() && c.Err == nil { // a pending mid-I/O crash may still fire
			c.Restart(n)
		}
		n.fs.CrashAfter(1<<40, 0)
	}
}

// RandomNetwork picks fault rates for a seed, from calm to very lossy.
func RandomNetwork(r *rand.Rand) Network {
	n := Network{MinDelay: time.Millisecond, MaxDelay: time.Duration(2+r.Intn(30)) * time.Millisecond}
	if r.Intn(3) > 0 {
		n.Drop = r.Float64() * 0.2
		n.Duplicate = r.Float64() * 0.2
		n.Slow = r.Float64() * 0.1
	}
	return n
}
