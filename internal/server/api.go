package server

import (
	"context"
	"encoding/json"
	"errors"
	"mime"
	"net/http"
	"time"

	"github.com/Diptyajeet/tiny-distributed-db/internal/engine"
	"github.com/Diptyajeet/tiny-distributed-db/internal/mvcc"
	"github.com/Diptyajeet/tiny-distributed-db/internal/raft"
	"github.com/Diptyajeet/tiny-distributed-db/internal/sql"
)

var raftLeader = raft.Leader.String()

// Request is the body of POST /v1/sql.
type Request struct {
	SQL  string      `json:"sql"`
	Args []sql.Value `json:"args,omitempty"`
	// Txn is the ID returned by BEGIN, for statements inside a transaction.
	Txn uint64 `json:"txn,omitempty,string"`
	// Session and Seq make a write safe to retry: a repeated pair is answered
	// from the stored result. Seq must grow with each new request.
	Session uint64 `json:"session,omitempty,string"`
	Seq     uint64 `json:"seq,omitempty,string"`
}

// Error is the body of every failed request.
type Error struct {
	Message string `json:"error"`
	Code    string `json:"code"`
	// Retryable means the same request may succeed if sent again. Inside a
	// transaction, start again from BEGIN.
	Retryable bool   `json:"retryable"`
	Leader    string `json:"leader,omitempty"`
}

func (e *Error) Error() string { return e.Message }

const maxBody = 8 << 20

func (n *Node) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/sql", jsonOnly(n.handleSQL))
	mux.HandleFunc("POST /v1/session", jsonOnly(n.handleSession))
	mux.HandleFunc("GET /v1/status", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, http.StatusOK, n.Status()) })
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		n.writeMetrics(w)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		select {
		case <-n.dead:
			http.Error(w, "stopped", http.StatusServiceUnavailable)
		default:
			w.Write([]byte("ok\n"))
		}
	})
	return mux
}

// jsonOnly stops web pages from using a visitor's browser to reach a database
// on localhost. A page cannot send this content type to another origin without
// a preflight request, which this server never approves. A page whose own host
// name resolves to this address needs no preflight, but browsers add an Origin
// header to every POST, and real clients do not.
func jsonOnly(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Origin") != "" {
			writeJSON(w, http.StatusForbidden, &Error{Message: "requests from web pages are not allowed", Code: "bad_request"})
			return
		}
		if t, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); t != "application/json" {
			writeJSON(w, http.StatusUnsupportedMediaType, &Error{Message: "Content-Type must be application/json", Code: "bad_request"})
			return
		}
		h(w, r)
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

var codes = []struct {
	err    error
	code   string
	status int
}{
	{engine.ErrNotLeader, "not_leader", http.StatusServiceUnavailable},
	{engine.ErrAborted, "aborted", http.StatusConflict},
	{engine.ErrUnknown, "unknown_outcome", http.StatusServiceUnavailable},
	{engine.ErrLost, "unknown_outcome", http.StatusConflict},
	{engine.ErrBusy, "busy", http.StatusConflict},
	{engine.ErrTooBig, "too_large", http.StatusRequestEntityTooLarge},
	{mvcc.ErrConflict, "conflict", http.StatusConflict},
	{mvcc.ErrTooOld, "too_old", http.StatusConflict},
	{mvcc.ErrStaleRequest, "stale_request", http.StatusConflict},
	{mvcc.ErrNoSession, "no_session", http.StatusBadRequest},
	{context.DeadlineExceeded, "timeout", http.StatusGatewayTimeout},
	{errStopped, "stopping", http.StatusServiceUnavailable},
}

func describe(err error) (e *Error, status int) {
	var syntax *sql.Error
	if errors.As(err, &syntax) {
		return &Error{Message: err.Error(), Code: "sql"}, http.StatusBadRequest
	}
	for _, c := range codes {
		if errors.Is(err, c.err) {
			retry := engine.Retryable(err) || c.code == "timeout" || c.code == "stopping"
			return &Error{Message: err.Error(), Code: c.code, Retryable: retry}, c.status
		}
	}
	return &Error{Message: err.Error(), Code: "internal"}, http.StatusInternalServerError
}

func (n *Node) fail(w http.ResponseWriter, r *http.Request, err error) {
	e, status := describe(err)
	if e.Code == "timeout" {
		e.Message = "no answer in time; the outcome of a write is unknown, so retry it with the same session and seq"
	}
	if e.Code == "not_leader" {
		if s := n.status.Load(); s.LeaderHTTP != "" && s.Leader != s.ID {
			e.Leader = s.LeaderHTTP
			// 307 makes clients repeat the same POST at the leader.
			w.Header().Set("Location", "http://"+s.LeaderHTTP+r.URL.Path)
			status = http.StatusTemporaryRedirect
		} else {
			w.Header().Set("Retry-After", "1")
			e.Message = "no leader is known; the cluster may be electing one or may lack a majority"
		}
	}
	writeJSON(w, status, e)
}

type reply struct {
	body []byte
	id   uint64
	err  error
}

// do runs start on the loop and waits for the callback it is given.
func (n *Node) do(ctx context.Context, start func(done func(reply))) reply {
	ctx, cancel := context.WithTimeout(ctx, n.cfg.RequestTimeout)
	defer cancel()
	ch := make(chan reply, 1) // buffered: nobody may be waiting any more
	if err := n.post(ctx, func() { start(func(r reply) { ch <- r }) }); err != nil {
		return reply{err: err}
	}
	select {
	case r := <-ch:
		return r
	case <-ctx.Done():
		return reply{err: ctx.Err()}
	case <-n.dead:
		select { // it may have been answered during shutdown
		case r := <-ch:
			return r
		default:
			return reply{err: errStopped}
		}
	}
}

func (n *Node) handleSession(w http.ResponseWriter, r *http.Request) {
	rep := n.do(r.Context(), func(done func(reply)) {
		n.eng.NewSession(func(id uint64, err error) { done(reply{id: id, err: err}) })
	})
	if rep.err != nil {
		n.fail(w, r, rep.err)
		return
	}
	writeJSON(w, http.StatusOK, struct {
		Session uint64 `json:"session,string"`
	}{rep.id})
}

func (n *Node) handleSQL(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	var q Request
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody)).Decode(&q); err != nil {
		writeJSON(w, http.StatusBadRequest, &Error{Message: "bad request body: " + err.Error(), Code: "bad_request"})
		return
	}
	st, err := sql.Parse(q.SQL)
	if err != nil {
		n.fail(w, r, err)
		return
	}
	kind, run := n.plan(st, q)
	rep := n.do(r.Context(), run)
	code := "ok"
	if rep.err != nil {
		e, _ := describe(rep.err)
		code = e.Code
	}
	n.metrics.observe(kind, code, time.Since(start))
	switch {
	case rep.err != nil:
		n.fail(w, r, rep.err)
	case rep.id != 0:
		writeJSON(w, http.StatusOK, struct {
			Txn     uint64 `json:"txn,string"`
			Message string `json:"message"`
		}{rep.id, "transaction started"})
	default:
		w.Header().Set("Content-Type", "application/json")
		w.Write(append(rep.body, '\n'))
	}
}

// plan picks the engine call for a statement. The function it returns runs on
// the loop goroutine.
func (n *Node) plan(st sql.Stmt, q Request) (kind string, run func(done func(reply))) {
	req := engine.Request{Session: q.Session, Seq: q.Seq}
	message := func(s string) []byte { b, _ := json.Marshal(&sql.Result{Message: s}); return b }
	usage := func(msg string) func(func(reply)) {
		return func(done func(reply)) { done(reply{err: &sql.Error{Msg: msg}}) }
	}
	finish := func(done func(reply)) engine.Done {
		return func(b []byte, err error) { done(reply{body: b, err: err}) }
	}
	switch st.(type) {
	case *sql.Begin:
		if q.Txn != 0 {
			return "begin", usage("a transaction is already open")
		}
		return "begin", func(done func(reply)) {
			n.eng.Begin(func(id uint64, err error) {
				if err == nil {
					n.idle[id] = time.Now()
				}
				done(reply{id: id, err: err})
			})
		}
	case *sql.Commit:
		if q.Txn == 0 {
			return "commit", usage("no transaction is open")
		}
		// The idle sweep forgets transactions that have ended. Forgetting one
		// here would leak it if the engine answers ErrBusy.
		return "commit", func(done func(reply)) {
			n.eng.Commit(q.Txn, req, message("transaction committed"), finish(done))
		}
	case *sql.Rollback:
		if q.Txn == 0 {
			return "rollback", usage("no transaction is open")
		}
		return "rollback", func(done func(reply)) {
			done(reply{body: message("transaction rolled back"), err: n.eng.Rollback(q.Txn)})
		}
	}
	kind = "write"
	switch st.(type) {
	case *sql.Select, *sql.ShowTables, *sql.Explain:
		kind = "read"
	}
	work := sql.Work(st, q.Args)
	return kind, func(done func(reply)) {
		if q.Txn == 0 {
			n.eng.Exec(req, work, finish(done))
			return
		}
		if _, ok := n.idle[q.Txn]; ok {
			n.idle[q.Txn] = time.Now()
		}
		n.eng.Do(q.Txn, work, finish(done))
	}
}
