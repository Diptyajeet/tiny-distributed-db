package sim

import (
	"errors"
	"testing"
	"time"

	"github.com/Diptyajeet/tiny-distributed-db/internal/engine"
	"github.com/Diptyajeet/tiny-distributed-db/internal/mvcc"
	"github.com/Diptyajeet/tiny-distributed-db/internal/raft"
)

// outcome runs one engine call on a node and waits for its callback.
type outcome struct {
	reply []byte
	err   error
	ok    bool
}

func (o *outcome) done(r []byte, err error) { o.reply, o.err, o.ok = r, err, true }

func (c *Cluster) call(n *Node, f func(e *engine.Engine, d engine.Done)) *outcome {
	o := &outcome{}
	f(n.E, o.done)
	c.Process(n)
	c.RunUntil(2*time.Second, func() bool { return o.ok })
	return o
}

func engineCluster(t *testing.T) (*Cluster, *Node) {
	t.Helper()
	c := New(Config{Seed: 1, Nodes: 3, Net: Network{MinDelay: time.Millisecond, MaxDelay: 3 * time.Millisecond}})
	if !c.RunUntil(5*time.Second, func() bool { return c.Leader() != nil }) {
		t.Fatal("no leader")
	}
	return c, c.Leader()
}

func put(k, v string) engine.Work {
	return func(tx *mvcc.Tx) ([]byte, error) { tx.Put([]byte(k), []byte(v)); return nil, nil }
}

func read(k string) engine.Work {
	return func(tx *mvcc.Tx) ([]byte, error) { v, _, err := tx.Get([]byte(k)); return v, err }
}

func (c *Cluster) mustBegin(t *testing.T, n *Node) (id uint64) {
	t.Helper()
	if o := c.call(n, func(e *engine.Engine, d engine.Done) { e.Begin(func(i uint64, err error) { id = i; d(nil, err) }) }); !o.ok || o.err != nil {
		t.Fatalf("begin: %+v", o)
	}
	return id
}

// A client may retry COMMIT while its first attempt is still replicating. The
// leader must not claim the transaction was aborted when it is about to commit.
func TestRetriedCommitIsNotFalselyAborted(t *testing.T) {
	c, l := engineCluster(t)
	var session uint64
	c.call(l, func(e *engine.Engine, d engine.Done) {
		e.NewSession(func(id uint64, err error) { session = id; d(nil, err) })
	})
	id := c.mustBegin(t, l)
	c.call(l, func(e *engine.Engine, d engine.Done) { e.Do(id, put("k", "v"), d) })
	req := engine.Request{Session: session, Seq: 1}
	commit := func(o *outcome) {
		l.E.Commit(id, req, []byte("stored"), o.done)
		c.Process(l)
	}
	c.Lose = func(m raft.Message) bool { return m.Type == raft.MsgApp } // heartbeats still pass
	var first, second outcome
	commit(&first)
	commit(&second)
	c.Run(100 * time.Millisecond)
	if first.ok || second.ok {
		t.Fatalf("answered while the commit was undecided: %+v %+v", first, second)
	}
	c.Lose = nil
	c.RunUntil(2*time.Second, func() bool { return first.ok && second.ok })
	for _, o := range []outcome{first, second} {
		if !o.ok || o.err != nil || string(o.reply) != "stored" {
			t.Fatalf("%+v", o)
		}
	}
}

func TestLeaderChangeAbortsOpenTransaction(t *testing.T) {
	c, l := engineCluster(t)
	id := c.mustBegin(t, l)
	c.call(l, func(e *engine.Engine, d engine.Done) { e.Do(id, put("k", "v"), d) })
	c.Partition([]uint64{l.ID}, []uint64{l.ID%3 + 1, (l.ID+1)%3 + 1})
	c.Run(2 * time.Second)
	if _, leads := l.R.Leader(); leads {
		t.Fatal("isolated leader kept leading")
	}
	if o := c.call(l, func(e *engine.Engine, d engine.Done) { e.Do(id, put("k", "w"), d) }); !engine.Retryable(o.err) {
		t.Fatalf("statement after losing leadership: %+v", o)
	}
	if o := c.call(l, func(e *engine.Engine, d engine.Done) { e.Exec(engine.Request{}, read("k"), d) }); !errors.Is(o.err, engine.ErrNotLeader) {
		t.Fatalf("a minority node answered a read: %+v", o)
	}
	c.Heal()
	c.Run(time.Second)
	if o := c.call(c.Leader(), func(e *engine.Engine, d engine.Done) { e.Exec(engine.Request{}, read("k"), d) }); o.err != nil || len(o.reply) != 0 {
		t.Fatalf("uncommitted write survived: %+v", o)
	}
}

func TestOpenTransactionSurvivesGC(t *testing.T) {
	c, l := engineCluster(t)
	exec := func(w engine.Work) *outcome {
		return c.call(l, func(e *engine.Engine, d engine.Done) { e.Exec(engine.Request{}, w, d) })
	}
	exec(put("k", "old"))
	id := c.mustBegin(t, l)
	exec(put("k", "new"))
	for range 5 {
		l.E.GC()
		c.Process(l)
		c.Run(50 * time.Millisecond)
	}
	o := c.call(l, func(e *engine.Engine, d engine.Done) { e.Do(id, read("k"), d) })
	if o.err != nil || string(o.reply) != "old" {
		t.Fatalf("snapshot changed under an open transaction: %+v", o)
	}
	if err := l.E.Rollback(id); err != nil {
		t.Fatal(err)
	}
	l.E.GC()
	c.Process(l)
	c.Run(time.Second)
	if w, _ := l.E.Store.Watermark(); w == 0 {
		t.Fatal("watermark never advanced")
	}
	// An idle cluster must not keep filling its log with collections.
	before := c.Committed()
	for range 20 {
		l.E.GC()
		c.Process(l)
		c.Run(20 * time.Millisecond)
	}
	if n := c.Committed() - before; n > 2 {
		t.Fatalf("%d entries committed while idle", n)
	}
}

func TestFailedStatementKeepsTransaction(t *testing.T) {
	c, l := engineCluster(t)
	id := c.mustBegin(t, l)
	do := func(w engine.Work) *outcome {
		return c.call(l, func(e *engine.Engine, d engine.Done) { e.Do(id, w, d) })
	}
	do(put("a", "1"))
	boom := errors.New("boom")
	if o := do(func(tx *mvcc.Tx) ([]byte, error) { tx.Put([]byte("a"), []byte("2")); return nil, boom }); o.err != boom {
		t.Fatal(o.err)
	}
	if o := do(read("a")); string(o.reply) != "1" {
		t.Fatalf("a failed statement left its writes behind: %q", o.reply)
	}
}

// A probe that never commits says nothing about the transaction it asked
// about. Chaos seed 841 found the engine reporting such a transaction as
// aborted after it had committed, so the client ran it twice.
func TestReplacedProbeIsNotAnAbort(t *testing.T) {
	c, old := engineCluster(t)
	var session uint64
	c.call(old, func(e *engine.Engine, d engine.Done) {
		e.NewSession(func(id uint64, err error) { session = id; d(nil, err) })
	})
	id := c.mustBegin(t, old)
	c.call(old, func(e *engine.Engine, d engine.Done) { e.Do(id, put("k", "v"), d) })
	req := engine.Request{Session: session, Seq: 1}
	if o := c.call(old, func(e *engine.Engine, d engine.Done) { e.Commit(id, req, []byte("stored"), d) }); o.err != nil {
		t.Fatal(o.err)
	}
	// The reply is lost, and so is the leader's link. It still accepts the
	// retry, but a new leader writes something else at the probe's index.
	c.Partition([]uint64{old.ID}, []uint64{old.ID%3 + 1, (old.ID+1)%3 + 1})
	var retry outcome
	old.E.Commit(id, req, nil, retry.done)
	c.Process(old)
	c.Run(2 * time.Second)
	c.Heal()
	if !c.RunUntil(5*time.Second, func() bool { return retry.ok }) {
		t.Fatal("no answer")
	}
	if !errors.Is(retry.err, engine.ErrUnknown) {
		t.Fatalf("got %v, want ErrUnknown", retry.err)
	}
	if o := c.call(c.Leader(), func(e *engine.Engine, d engine.Done) { e.Commit(id, req, nil, d) }); o.err != nil || string(o.reply) != "stored" {
		t.Fatalf("asking the new leader: %+v", o)
	}
}

// Without a session nobody can say what happened to an earlier COMMIT, so the
// answer must not claim that starting over is safe.
func TestCommitWithoutSessionAdmitsUncertainty(t *testing.T) {
	c, l := engineCluster(t)
	id := c.mustBegin(t, l)
	c.call(l, func(e *engine.Engine, d engine.Done) { e.Do(id, put("k", "v"), d) })
	commit := func() *outcome {
		return c.call(l, func(e *engine.Engine, d engine.Done) { e.Commit(id, engine.Request{}, nil, d) })
	}
	if o := commit(); o.err != nil {
		t.Fatal(o.err)
	}
	if o := commit(); o.err == nil || engine.Retryable(o.err) {
		t.Fatalf("a repeated COMMIT that had succeeded got %v, which invites a second run", o.err)
	}
}
