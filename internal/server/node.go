package server

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Diptyajeet/tiny-distributed-db/internal/engine"
	"github.com/Diptyajeet/tiny-distributed-db/internal/raft"
	"github.com/Diptyajeet/tiny-distributed-db/internal/replica"
	"github.com/Diptyajeet/tiny-distributed-db/internal/storage"
)

// Node is a running server. One goroutine, loop, owns the engine. Everything
// else reaches it by posting functions to inbox.
type Node struct {
	cfg   Config
	eng   *engine.Engine
	tr    *transport
	http  *http.Server
	inbox chan func()
	stop  chan struct{}
	dead  chan struct{} // closed when loop has exited
	err   error         // why loop exited; read after dead is closed
	once  sync.Once

	status  atomic.Pointer[Status]
	metrics *metrics
	idle    map[uint64]time.Time // open transactions and when they were last used
}

// Status is what /v1/status reports.
type Status struct {
	ID           uint64            `json:"id"`
	Role         string            `json:"role"`
	Term         uint64            `json:"term"`
	Leader       uint64            `json:"leader"`
	LeaderHTTP   string            `json:"leader_http,omitempty"`
	Commit       uint64            `json:"commit"`
	Applied      uint64            `json:"applied"`
	FirstLog     uint64            `json:"first_log"`
	LastLog      uint64            `json:"last_log"`
	Match        map[uint64]uint64 `json:"match,omitempty"`
	Transactions int               `json:"open_transactions"`
	Tables       int               `json:"sstables"`
	Bytes        uint64            `json:"sstable_bytes"`
	Version      string            `json:"version"`
	Nodes        []Member          `json:"nodes"`
}

// Start recovers the node from disk and begins serving.
func Start(cfg Config) (*Node, error) {
	if err := cfg.defaults(); err != nil {
		return nil, err
	}
	// Taking the ports first also stops two processes sharing one directory by
	// mistake, since they would use the same configuration.
	raftLn, err := net.Listen("tcp", cfg.ListenRaft)
	if err != nil {
		return nil, err
	}
	httpLn, err := net.Listen("tcp", cfg.ListenHTTP)
	if err != nil {
		raftLn.Close()
		return nil, err
	}
	if err := claim(cfg.Dir, cfg.ID); err != nil {
		raftLn.Close()
		httpLn.Close()
		return nil, err
	}
	eng, err := engine.Open(replica.Config{
		ID: cfg.ID, Peers: cfg.Cluster.ids(), Dir: cfg.Dir, Rand: rand.IntN, KeepEntries: cfg.KeepEntries,
		Storage: storage.Options{},
	})
	if err != nil {
		raftLn.Close()
		httpLn.Close()
		return nil, err
	}
	n := &Node{cfg: cfg, eng: eng, inbox: make(chan func(), 4096), stop: make(chan struct{}), dead: make(chan struct{}),
		metrics: newMetrics(), idle: map[uint64]time.Time{}}
	eng.Spawn = func(work, after func()) {
		go func() {
			work()
			n.post(context.Background(), after)
		}()
	}
	n.tr = newTransport(raftLn, cfg.ID, cfg.Cluster, func(m raft.Message) {
		select {
		case n.inbox <- func() { n.eng.R.Step(m) }:
		case <-n.dead:
		}
	}, cfg.Logf)
	n.publish()
	n.http = &http.Server{Handler: n.handler(), ReadHeaderTimeout: 10 * time.Second}
	n.tr.start()
	go n.loop()
	go n.http.Serve(httpLn)
	cfg.Logf("node %d: raft on %s, http on %s, data in %s, applied index %d", cfg.ID, raftLn.Addr(), httpLn.Addr(), cfg.Dir, eng.R.Applied())
	return n, nil
}

// claim ties a data directory to one node. Running another node on it would
// let a single disk vote twice.
func claim(dir string, id uint64) error {
	name, want := filepath.Join(dir, "NODE"), fmt.Sprintf("%d\n", id)
	b, err := os.ReadFile(name)
	switch {
	case errors.Is(err, os.ErrNotExist):
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
		return os.WriteFile(name, []byte(want), 0o644)
	case err != nil:
		return err
	case len(b) > 0 && string(b) != want: // empty after a badly timed crash
		return fmt.Errorf("data directory %s belongs to node %s, not node %d", dir, strings.TrimSpace(string(b)), id)
	}
	return nil
}

// post runs fn on the loop goroutine. It fails if the node stops first.
func (n *Node) post(ctx context.Context, fn func()) error {
	select {
	case n.inbox <- fn:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-n.dead:
		return errStopped
	}
}

var errStopped = errors.New("the node is shutting down")

func (n *Node) loop() {
	defer close(n.dead)
	tick := time.NewTicker(n.cfg.Tick)
	defer tick.Stop()
	slow := time.NewTicker(time.Second)
	defer slow.Stop()
	for {
		select {
		case fn := <-n.inbox:
			fn()
			// Handling what has queued up together shares one fsync and one
			// round of messages between concurrent requests.
			for i := 0; i < 1024 && len(n.inbox) > 0; i++ {
				(<-n.inbox)()
			}
		case <-tick.C:
			n.eng.R.Tick()
		case <-slow.C:
			n.eng.GC()
			for id, used := range n.idle {
				if time.Since(used) > n.cfg.TxnIdleTimeout && n.eng.Rollback(id) == nil {
					delete(n.idle, id)
				}
			}
		case <-n.stop:
			n.eng.Abandon()
			n.err = n.eng.R.Close()
			return
		}
		if _, err := n.eng.Process(n.tr.send); err != nil {
			// Memory and disk may now disagree. Only a restart is safe.
			n.err = fmt.Errorf("node %d stopped: %w", n.cfg.ID, err)
			n.cfg.Logf("%v", n.err)
			n.eng.Abandon()
			n.eng.R.Close()
			return
		}
		n.publish()
	}
}

func (n *Node) publish() {
	s := n.eng.R.Status()
	old := n.status.Load()
	st := &Status{ID: s.ID, Role: s.Role.String(), Term: s.Term, Leader: s.Leader, Commit: s.Commit, Applied: n.eng.R.Applied(),
		FirstLog: s.First, LastLog: s.Last, Match: s.Match, Transactions: n.eng.OpenTxns(), Version: n.cfg.Version, Nodes: n.cfg.Cluster.Nodes}
	if m := n.cfg.Cluster.member(s.Leader); m != nil {
		st.LeaderHTTP = m.HTTP
	}
	if old != nil && old.Leader != s.Leader && s.Leader != 0 {
		n.metrics.leaderChanges.Add(1)
		n.cfg.Logf("node %d: node %d leads term %d", s.ID, s.Leader, s.Term)
	}
	if s.Role == raft.Leader && (old == nil || old.Term != s.Term || old.Role != st.Role) {
		n.metrics.electionsWon.Add(1)
	}
	n.status.Store(st)
}

// Status returns the state as of the last loop iteration.
func (n *Node) Status() Status {
	s := *n.status.Load()
	d := n.eng.R.DB().Stats()
	s.Tables, s.Bytes = d.Tables, d.Bytes
	return s
}

// Done is closed when the node stops, whether asked to or because of a fault.
func (n *Node) Done() <-chan struct{} { return n.dead }

// Shutdown finishes requests in progress, then stops. The other nodes elect a
// new leader if this one was leading.
func (n *Node) Shutdown(ctx context.Context) error {
	n.once.Do(func() {
		n.http.Shutdown(ctx)
		close(n.stop)
		<-n.dead
		n.http.Close()
		n.tr.close()
	})
	return n.err
}
