package sim

import (
	"errors"
	"time"

	"github.com/Diptyajeet/tiny-distributed-db/internal/engine"
)

// ErrTimeout is what a client sees when a node dies or is cut off.
var ErrTimeout = errors.New("sim: request timed out")

// Client talks to the cluster as a real one would: it guesses the leader,
// times out, and retries with the same request ID until the outcome is known.
type Client struct {
	C       *Cluster
	Timeout time.Duration
	Session uint64
	Seq     uint64
	node    int
	// Retries counts attempts after the first.
	Retries int
	// OnRetry, if set, is told why an attempt failed.
	OnRetry func(error)
}

func (c *Cluster) NewClient() *Client {
	return &Client{C: c, Timeout: 700 * time.Millisecond, node: c.Rand.Intn(len(c.Nodes))}
}

// Call makes one request to the client's current node. done runs exactly once.
func (cl *Client) Call(send func(*engine.Engine, engine.Done), done engine.Done) {
	c, n := cl.C, cl.C.Nodes[cl.node]
	finished := false
	finish := func(reply []byte, err error) {
		if finished {
			return
		}
		finished = true
		// The reply takes time to arrive, and by then things may have changed.
		c.After(time.Duration(1+c.Rand.Intn(5))*time.Millisecond, func() { done(reply, err) })
	}
	c.After(cl.Timeout, func() { finish(nil, ErrTimeout) })
	if n.Up() {
		send(n.E, finish)
		c.Process(n)
	}
}

// another picks a different node after a failure, following a leader hint half
// of the time.
func (cl *Client) another(err error) {
	c := cl.C
	if errors.Is(err, engine.ErrNotLeader) || errors.Is(err, ErrTimeout) {
		if n := c.Nodes[cl.node]; n.Up() && c.Rand.Intn(2) == 0 {
			if l, _ := n.R.Leader(); l != 0 && int(l-1) != cl.node {
				cl.node = int(l - 1)
				return
			}
		}
		cl.node = c.Rand.Intn(len(c.Nodes))
	}
}

func (cl *Client) retry(err error, fn func()) {
	cl.Retries++
	if cl.OnRetry != nil {
		cl.OnRetry(err)
	}
	cl.another(err)
	cl.C.After(time.Duration(5+cl.C.Rand.Intn(100))*time.Millisecond, fn)
}

func transient(err error) bool { return engine.Retryable(err) || errors.Is(err, ErrTimeout) }

// Register opens a session, retrying until it succeeds.
func (cl *Client) Register(done func()) {
	var id uint64
	cl.Call(func(e *engine.Engine, d engine.Done) {
		e.NewSession(func(i uint64, err error) { id = i; d(nil, err) })
	}, func(_ []byte, err error) {
		if err != nil {
			cl.retry(err, func() { cl.Register(done) })
			return
		}
		cl.Session = id
		done()
	})
}

// Exec runs one autocommit statement exactly once.
func (cl *Client) Exec(w engine.Work, done engine.Done) {
	cl.Seq++
	req := engine.Request{Session: cl.Session, Seq: cl.Seq}
	var try func()
	try = func() {
		cl.Call(func(e *engine.Engine, d engine.Done) { e.Exec(req, w, d) }, func(reply []byte, err error) {
			if transient(err) {
				cl.retry(err, try)
				return
			}
			done(reply, err)
		})
	}
	try()
}

// Transact runs statements in one BEGIN...COMMIT exactly once, starting over
// whenever the transaction is known to have had no effect. A non-retryable
// statement error rolls back and is returned.
func (cl *Client) Transact(stmts []engine.Work, reply []byte, done engine.Done) {
	cl.Seq++
	var begin func()
	var stmt func(id uint64, i int)
	begin = func() { cl.Begin(func(id uint64) { stmt(id, 0) }) }
	stmt = func(id uint64, i int) {
		if i == len(stmts) {
			cl.Commit(id, reply, func(r []byte, err error) {
				if transient(err) {
					cl.retry(err, begin)
					return
				}
				done(r, err)
			})
			return
		}
		cl.Statement(id, stmts[i], func(_ []byte, err error) {
			switch {
			case transient(err):
				cl.retry(err, begin)
			case err != nil:
				cl.Rollback(id, func() { done(nil, err) })
			default:
				stmt(id, i+1)
			}
		})
	}
	begin()
}

// Begin opens a transaction, retrying until some leader accepts it.
func (cl *Client) Begin(done func(id uint64)) {
	var id uint64
	cl.Call(func(e *engine.Engine, d engine.Done) {
		e.Begin(func(i uint64, err error) { id = i; d(nil, err) })
	}, func(_ []byte, err error) {
		if err != nil {
			cl.retry(err, func() { cl.Begin(done) })
			return
		}
		done(id)
	})
}

// Statement makes one attempt to run a statement in an open transaction.
func (cl *Client) Statement(id uint64, w engine.Work, done engine.Done) {
	cl.Call(func(e *engine.Engine, d engine.Done) { e.Do(id, w, d) }, done)
}

func (cl *Client) Rollback(id uint64, done func()) {
	cl.Call(func(e *engine.Engine, d engine.Done) { d(nil, e.Rollback(id)) }, func([]byte, error) { done() })
}

// Commit asks until the outcome is known. Any error means that the transaction
// had no effect. The caller must have advanced Seq since the last request.
func (cl *Client) Commit(id uint64, reply []byte, done engine.Done) {
	req := engine.Request{Session: cl.Session, Seq: cl.Seq}
	var try func()
	try = func() {
		cl.Call(func(e *engine.Engine, d engine.Done) { e.Commit(id, req, reply, d) }, func(r []byte, err error) {
			if errors.Is(err, ErrTimeout) || errors.Is(err, engine.ErrUnknown) || errors.Is(err, engine.ErrNotLeader) {
				cl.retry(err, try) // it may have committed: ask, do not redo
				return
			}
			done(r, err)
		})
	}
	try()
}

// Node is the server the client talks to at the moment.
func (cl *Client) Node() uint64 { return uint64(cl.node + 1) }

// Use makes the client talk to a given node first.
func (cl *Client) Use(node uint64) { cl.node = int(node - 1) }
