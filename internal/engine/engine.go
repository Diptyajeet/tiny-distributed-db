// Package engine runs client transactions against a replica. It is event
// driven: every request takes a callback, and nothing happens until the owner
// calls Process. The server drives it from one goroutine, and the simulator
// from its virtual clock.
package engine

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/Diptyajeet/tiny-distributed-db/internal/mvcc"
	"github.com/Diptyajeet/tiny-distributed-db/internal/raft"
	"github.com/Diptyajeet/tiny-distributed-db/internal/replica"
	"github.com/Diptyajeet/tiny-distributed-db/internal/storage"
)

var (
	// ErrNotLeader means nothing happened: retry on the leader.
	ErrNotLeader = errors.New("not the leader")
	// ErrAborted means the transaction is gone and had no effect.
	ErrAborted = errors.New("transaction not found: it already ended or a leader change aborted it; retry the transaction")
	// ErrUnknown means the commit may or may not have happened. Retrying with
	// the same session and sequence number is safe.
	ErrUnknown = errors.New("outcome unknown: leadership changed during commit; retry with the same request id")
	// ErrLost answers a repeated COMMIT that carries no session. The first
	// attempt may have committed, so it is not safe to start over.
	ErrLost   = errors.New("transaction not found: an earlier COMMIT may have succeeded; send COMMIT with a session and seq to get a definite answer")
	ErrBusy   = errors.New("transaction is already running a statement")
	ErrTooBig = errors.New("transaction is too large")
)

// MaxTxnBytes bounds a transaction's buffered writes.
const MaxTxnBytes = 16 << 20

const (
	maxAttempts = 20
	gcBatch     = 4000
)

// Retryable reports whether running the whole transaction again may succeed.
func Retryable(err error) bool {
	for _, e := range []error{ErrNotLeader, ErrAborted, ErrUnknown, mvcc.ErrConflict, mvcc.ErrTooOld} {
		if errors.Is(err, e) {
			return true
		}
	}
	return false
}

// Request identifies a client operation for deduplication. The zero value
// opts out, in which case a retried write may be applied twice.
type Request struct{ Session, Seq uint64 }

// Work runs one statement. Its reply is returned to the client and, for a
// write with a Request, stored so that a retry gets the same answer.
type Work func(tx *mvcc.Tx) (reply []byte, err error)

// Done receives the outcome of a request, exactly once.
type Done func(reply []byte, err error)

type Engine struct {
	R     *replica.Replica
	Store *mvcc.Store
	// Spawn runs work, then runs after on the owner's goroutine. The default
	// runs both at once. The server uses it to keep long reads from delaying
	// heartbeats.
	Spawn func(work, after func())

	term     uint64 // the term this node leads, or 0
	nextID   uint64
	newReads []func(error)
	reads    map[uint64][]func(error)
	props    map[uint64]proposal
	txns     map[uint64]*txn
	active   map[*mvcc.Tx]struct{} // snapshots that garbage collection must keep
	fired    bool                  // a callback ran, so there may be more to do
	garbage  bool                  // something changed since the last collection
}

type proposal struct {
	term uint64
	done func(mvcc.Result, error)
}

type txn struct {
	tx   *mvcc.Tx
	busy bool
}

// Open recovers a node. NewSM and the bloom setting are filled in.
func Open(cfg replica.Config) (*Engine, error) {
	e := &Engine{
		Spawn: func(work, after func()) { work(); after() },
		reads: map[uint64][]func(error){}, props: map[uint64]proposal{},
		txns: map[uint64]*txn{}, active: map[*mvcc.Tx]struct{}{},
	}
	cfg.Storage.BloomPrefix = mvcc.BloomPrefix
	cfg.NewSM = func(db *storage.DB) (replica.StateMachine, error) {
		s, err := mvcc.Open(db)
		e.Store = s
		return s, err
	}
	var err error
	e.R, err = replica.Open(cfg)
	return e, err
}

// Process performs all outstanding work: persistence, messages, applying, and
// callbacks. Call it after any input. An error is fatal to the node.
func (e *Engine) Process(send func(raft.Message)) (applied []replica.Applied, err error) {
	for {
		e.fired = false
		e.checkLeadership()
		if len(e.newReads) > 0 {
			// One quorum round serves every read that is waiting.
			fns := e.newReads
			e.newReads = nil
			e.nextID++
			if e.R.ReadIndex(e.nextID) != nil {
				for _, fn := range fns {
					fn(ErrNotLeader)
				}
			} else {
				e.reads[e.nextID] = fns
			}
		}
		out, err := e.R.Process(send)
		if err != nil {
			return applied, err
		}
		applied = append(applied, out.Applied...)
		for _, a := range out.Applied {
			if r, ok := a.Result.(mvcc.Result); ok && (!r.GC || r.More) {
				e.garbage = true
			}
			if p, ok := e.props[a.Index]; ok {
				delete(e.props, a.Index)
				e.fired = true
				if p.term == a.Term {
					p.done(a.Result.(mvcc.Result), nil)
				} else {
					p.done(mvcc.Result{}, ErrAborted) // another entry took its place
				}
			}
		}
		if out.Restored {
			// The snapshot may or may not include these commands.
			for _, i := range slices.Sorted(maps.Keys(e.props)) {
				if i <= e.R.Applied() {
					e.failProp(i, ErrUnknown)
				}
			}
		}
		e.checkLeadership()
		for _, id := range out.Reads {
			if fns, ok := e.reads[id]; ok {
				delete(e.reads, id)
				e.fired = true
				for _, fn := range fns {
					fn(nil)
				}
			}
		}
		if !e.fired && len(e.newReads) == 0 {
			return applied, nil
		}
	}
}

func (e *Engine) failProp(i uint64, err error) {
	p := e.props[i]
	delete(e.props, i)
	e.fired = true
	p.done(mvcc.Result{}, err)
}

// checkLeadership drops everything tied to a term this node no longer leads.
// Proposals stay: this node may still learn that they committed.
func (e *Engine) checkLeadership() {
	s := e.R.Status()
	term := uint64(0)
	if s.Role == raft.Leader {
		term = s.Term
	}
	if term == e.term {
		return
	}
	e.term = term
	// Raft forgets pending reads when a term ends, so answer them here.
	old := e.reads
	e.reads = map[uint64][]func(error){}
	for _, id := range slices.Sorted(maps.Keys(old)) {
		for _, fn := range old[id] {
			e.fired = true
			fn(ErrNotLeader)
		}
	}
	for id, t := range e.txns {
		delete(e.txns, id)
		if !t.busy {
			e.release(t.tx)
		}
	}
}

func (e *Engine) release(tx *mvcc.Tx) {
	tx.Release()
	delete(e.active, tx)
}

// begin calls fn with a transaction whose snapshot includes every write
// acknowledged before begin was called.
func (e *Engine) begin(fn func(*mvcc.Tx, error)) {
	if _, leads := e.R.Leader(); !leads {
		fn(nil, ErrNotLeader)
		return
	}
	e.newReads = append(e.newReads, func(err error) {
		if err != nil {
			fn(nil, err)
			return
		}
		tx := e.Store.Begin(e.R.Applied())
		e.active[tx] = struct{}{}
		fn(tx, nil)
	})
}

func (e *Engine) propose(data []byte, done func(mvcc.Result, error)) {
	i, term, err := e.R.Propose(data)
	if errors.Is(err, raft.ErrNotLeader) {
		err = ErrNotLeader
	}
	if err != nil {
		done(mvcc.Result{}, err)
		return
	}
	e.props[i] = proposal{term, done}
}

// NewSession registers a client and returns its ID.
func (e *Engine) NewSession(done func(id uint64, err error)) {
	e.propose(mvcc.EncodeNewSession(), func(r mvcc.Result, err error) { done(r.Version, err) })
}

// answered reports whether req was already carried out.
func (e *Engine) answered(req Request) (reply []byte, ok bool, err error) {
	if req.Session == 0 {
		return nil, false, nil
	}
	s, err := e.Store.Session(req.Session)
	switch {
	case err != nil:
		return nil, false, err
	case s == nil:
		return nil, false, mvcc.ErrNoSession
	case req.Seq == 0 || req.Seq < s.Seq:
		return nil, false, mvcc.ErrStaleRequest
	case req.Seq == s.Seq:
		return s.Reply, true, nil
	}
	return nil, false, nil
}

// Exec runs one statement as its own transaction. Writes that lose a race are
// run again, so the caller sees a conflict only under heavy contention.
func (e *Engine) Exec(req Request, w Work, done Done) { e.exec(req, w, done, 1) }

func (e *Engine) exec(req Request, w Work, done Done, attempt int) {
	e.begin(func(tx *mvcc.Tx, err error) {
		if err != nil {
			done(nil, err)
			return
		}
		if reply, ok, err := e.answered(req); ok || err != nil {
			e.release(tx)
			done(reply, err)
			return
		}
		tx.TrackReads = true
		term := e.term
		var reply []byte
		e.Spawn(func() { reply, err = w(tx) }, func() {
			e.release(tx)
			switch {
			case err != nil:
				done(nil, err)
			case tx.ReadOnly():
				done(reply, nil)
			case tx.Size() > MaxTxnBytes:
				done(nil, ErrTooBig)
			case e.term != term:
				done(nil, ErrNotLeader)
			default:
				e.propose(tx.Txn(req.Session, req.Seq, reply).Encode(), func(r mvcc.Result, err error) {
					if err == nil {
						err = r.Err()
					}
					switch {
					case errors.Is(err, mvcc.ErrConflict) && attempt < maxAttempts:
						e.exec(req, w, done, attempt+1)
					case err != nil:
						done(nil, err)
					case r.Replay:
						done([]byte(r.Reply), nil)
					default:
						done(reply, nil)
					}
				})
			}
		})
	})
}

// Begin opens a transaction. It lives in this leader's memory only, so losing
// leadership aborts it.
func (e *Engine) Begin(done func(id uint64, err error)) {
	e.begin(func(tx *mvcc.Tx, err error) {
		if err != nil {
			done(0, err)
			return
		}
		e.nextID++
		// The term makes the ID unique across leaders, so an ID from an old
		// leader is never mistaken for a local transaction.
		id := e.term<<32 | e.nextID&0xffffffff
		e.txns[id] = &txn{tx: tx}
		done(id, nil)
	})
}

// Do runs one statement in an open transaction. If it fails, its own writes
// are undone and the transaction stays open.
func (e *Engine) Do(id uint64, w Work, done Done) {
	t := e.txns[id]
	switch {
	case t == nil:
		done(nil, ErrAborted)
		return
	case t.busy:
		done(nil, ErrBusy)
		return
	}
	t.busy = true
	mark := t.tx.Mark()
	var reply []byte
	var err error
	e.Spawn(func() {
		reply, err = w(t.tx)
		if err == nil && t.tx.Size() > MaxTxnBytes {
			err = ErrTooBig
		}
		if err != nil {
			t.tx.Undo(mark)
		}
		t.tx.Release()
	}, func() {
		t.busy = false
		if e.txns[id] != t { // leadership was lost meanwhile
			e.release(t.tx)
			done(nil, ErrAborted)
			return
		}
		done(reply, err)
	})
}

// Commit ends a transaction. If the transaction is unknown here but req shows
// that it already committed, Commit returns the stored reply.
func (e *Engine) Commit(id uint64, req Request, reply []byte, done Done) {
	t := e.txns[id]
	if t == nil {
		if req.Session == 0 {
			done(nil, ErrLost)
			return
		}
		// An earlier attempt at this same commit may still be in the log.
		e.propose(mvcc.EncodeProbe(req.Session, req.Seq), func(r mvcc.Result, err error) {
			if err == nil {
				err = r.Err()
			}
			switch {
			case errors.Is(err, ErrAborted):
				// Another entry took the probe's place. That says nothing
				// about the commit it was asking about.
				err = ErrUnknown
			case errors.Is(err, mvcc.ErrNotApplied):
				err = ErrAborted
			}
			if err != nil {
				done(nil, err)
				return
			}
			done([]byte(r.Reply), nil)
		})
		return
	}
	if t.busy {
		done(nil, ErrBusy)
		return
	}
	delete(e.txns, id)
	e.release(t.tx)
	if t.tx.ReadOnly() {
		done(reply, nil)
		return
	}
	e.propose(t.tx.Txn(req.Session, req.Seq, reply).Encode(), func(r mvcc.Result, err error) {
		if err == nil {
			err = r.Err()
		}
		if r.Replay {
			reply = []byte(r.Reply)
		}
		if err != nil {
			done(nil, err)
			return
		}
		done(reply, nil)
	})
}

// Rollback discards a transaction. Rolling back an unknown one is not an error.
func (e *Engine) Rollback(id uint64) error {
	t := e.txns[id]
	if t == nil {
		return nil
	}
	if t.busy {
		return ErrBusy
	}
	delete(e.txns, id)
	e.release(t.tx)
	return nil
}

// OpenTxns counts transactions started with Begin.
func (e *Engine) OpenTxns() int { return len(e.txns) }

// GC proposes one round of garbage collection, never past an open snapshot.
// Call it periodically; followers ignore it.
func (e *Engine) GC() {
	if e.term == 0 || !e.garbage {
		return
	}
	w := e.R.Applied()
	for tx := range e.active {
		w = min(w, tx.Snapshot)
	}
	e.garbage = w < e.R.Applied() // an open snapshot holds some back
	e.propose(mvcc.EncodeGC(w, gcBatch), func(mvcc.Result, error) {})
}

// Abandon fails every pending request. Use it when the node is shutting down.
func (e *Engine) Abandon() {
	for _, i := range slices.Sorted(maps.Keys(e.props)) {
		e.failProp(i, ErrUnknown)
	}
	for _, id := range slices.Sorted(maps.Keys(e.reads)) {
		fns := e.reads[id]
		delete(e.reads, id)
		for _, fn := range fns {
			fn(ErrNotLeader)
		}
	}
	fns := e.newReads
	e.newReads = nil
	for _, fn := range fns {
		fn(ErrNotLeader)
	}
}

func (r Request) String() string { return fmt.Sprintf("%d/%d", r.Session, r.Seq) }
