package demo

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/Diptyajeet/tiny-distributed-db/internal/engine"
	"github.com/Diptyajeet/tiny-distributed-db/internal/sim"
	"github.com/Diptyajeet/tiny-distributed-db/internal/sql"
)

const maxLines = 40

// Line is one statement and its outcome.
type Line struct {
	ID    int    `json:"id"`
	SQL   string `json:"sql"`
	State string `json:"state"` // waiting, running, ok or error
	Out   string `json:"out"`
	Tries int    `json:"tries"` // failed attempts so far
	Why   string `json:"why"`   // the last failed attempt
	stmt  sql.Stmt
	only  uint64 // ask this node once instead of finding the leader
}

// Session is what the page shows of one SQL client.
type Session struct {
	Name  string `json:"name"`
	Open  bool   `json:"open"` // inside BEGIN ... COMMIT
	Node  uint64 `json:"node"` // the server it talks to
	Lines []Line `json:"lines"`
}

type session struct {
	d     *Demo
	name  string
	cl    *sim.Client
	ready bool // registered with the cluster
	busy  *Line
	queue []*Line
	lines []*Line
	txn   uint64
}

func newSession(d *Demo, name string) *session {
	s := &session{d: d, name: name, cl: d.c.NewClient()}
	s.cl.Timeout = 1200 * time.Millisecond
	s.cl.Register(func() { s.ready = true; s.pump() })
	s.cl.OnRetry = func(err error) {
		if s.busy != nil {
			s.busy.Tries++
			s.busy.Why = err.Error()
		}
	}
	return s
}

func (s *session) idle() bool { return s.busy == nil && len(s.queue) == 0 }

func (s *session) add(text string, st sql.Stmt, only uint64) *Line {
	s.d.nextID++
	l := &Line{ID: s.d.nextID, SQL: text, State: "waiting", stmt: st, only: only}
	s.lines = append(s.lines, l)
	if len(s.lines) > maxLines {
		s.lines = slices.Delete(s.lines, 0, len(s.lines)-maxLines)
	}
	return l
}

// enter queues one or more statements.
func (s *session) enter(text string) {
	stmts, rest := sql.Split(text)
	if strings.TrimSpace(rest) != "" {
		stmts = append(stmts, rest)
	}
	for _, q := range stmts {
		q = strings.TrimSpace(q)
		st, err := sql.Parse(q)
		l := s.add(q, st, 0)
		if err != nil {
			l.State, l.Out = "error", err.Error()
			break // the rest may depend on it
		}
		s.queue = append(s.queue, l)
	}
	s.pump()
}

// ask sends a statement to one node, once.
func (s *session) ask(node uint64, text string) {
	st, err := sql.Parse(text)
	if err != nil {
		panic(err) // scenarios are fixed text
	}
	s.queue = append(s.queue, s.add(text, st, node))
	s.pump()
}

func (s *session) pump() {
	if !s.ready || s.busy != nil || len(s.queue) == 0 {
		return
	}
	l := s.queue[0]
	s.queue = s.queue[1:]
	s.busy = l
	l.State = "running"
	finish := func(out string, err error) {
		l.State, l.Out = "ok", out
		if err != nil {
			l.State, l.Out = "error", err.Error()
		}
		s.busy = nil
		s.pump()
	}
	result := func(b []byte, err error) {
		if err != nil {
			finish("", err)
			return
		}
		r := &sql.Result{}
		err = json.Unmarshal(b, r)
		finish(r.Format(), err)
	}
	end := func(out string) engine.Done {
		return func(_ []byte, err error) {
			s.txn = 0
			finish(out, err)
		}
	}
	switch l.stmt.(type) {
	case *sql.Begin:
		if s.txn != 0 {
			finish("", errors.New("a transaction is already open"))
			return
		}
		s.cl.Seq++ // numbers the COMMIT
		s.cl.Begin(func(id uint64) { s.txn = id; finish("transaction started", nil) })
	case *sql.Commit:
		if s.txn == 0 {
			finish("", errors.New("no transaction is open"))
			return
		}
		s.cl.Commit(s.txn, nil, end("transaction committed"))
	case *sql.Rollback:
		if s.txn == 0 {
			finish("", errors.New("no transaction is open"))
			return
		}
		s.cl.Rollback(s.txn, func() { end("transaction rolled back")(nil, nil) })
	default:
		w := sql.Work(l.stmt, nil)
		switch {
		case l.only != 0:
			s.cl.Use(l.only)
			s.cl.Call(func(e *engine.Engine, d engine.Done) { e.Exec(engine.Request{}, w, d) }, result)
		case s.txn != 0:
			s.cl.Statement(s.txn, w, func(b []byte, err error) {
				if engine.Retryable(err) || errors.Is(err, sim.ErrTimeout) {
					s.txn = 0 // it lived in that leader's memory
				}
				result(b, err)
			})
		default:
			s.cl.Exec(w, result)
		}
	}
}

func (s *session) state() Session {
	out := Session{Name: s.name, Open: s.txn != 0, Node: s.cl.Node(), Lines: []Line{}}
	for _, l := range s.lines {
		out.Lines = append(out.Lines, *l)
	}
	return out
}
