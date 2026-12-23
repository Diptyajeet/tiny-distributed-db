package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Diptyajeet/tiny-distributed-db/internal/engine"
	"github.com/Diptyajeet/tiny-distributed-db/internal/mvcc"
	"github.com/Diptyajeet/tiny-distributed-db/internal/sql"
)

func single(t *testing.T, idle time.Duration) *Node {
	t.Helper()
	n, err := Start(Config{ID: 1, Dir: t.TempDir(), ListenRaft: "127.0.0.1:0", ListenHTTP: "127.0.0.1:0", TxnIdleTimeout: idle,
		Tick: 5 * time.Millisecond, Cluster: &Cluster{Nodes: []Member{{ID: 1, Raft: "127.0.0.1:1", HTTP: "127.0.0.1:2"}}}, Logf: t.Logf})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { n.Shutdown(context.Background()) })
	waitFor(t, "a leader", func() bool { return n.Status().Role == raftLeader })
	return n
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// A page that points its own host name at 127.0.0.1 can send JSON here, but
// the browser always adds an Origin header.
func TestBrowserRequestsAreRefused(t *testing.T) {
	n := single(t, time.Minute)
	for origin, want := range map[string]int{"": 200, "http://evil.example": 403, "null": 403} {
		r := httptest.NewRequest("POST", "/v1/sql", strings.NewReader(`{"sql":"SELECT 1"}`))
		r.Header.Set("Content-Type", "application/json")
		if origin != "" {
			r.Header.Set("Origin", origin)
		}
		w := httptest.NewRecorder()
		n.handler().ServeHTTP(w, r)
		if w.Code != want {
			t.Errorf("origin %q: got %d %s, want %d", origin, w.Code, w.Body, want)
		}
	}
	if w := httptest.NewRecorder(); true {
		n.handler().ServeHTTP(w, httptest.NewRequest("GET", "/healthz", nil))
		if w.Code != http.StatusOK {
			t.Errorf("healthz: %d", w.Code)
		}
	}
}

// COMMIT during a running statement fails, and leaves the transaction open. If
// the client then disappears, the idle timeout must still end it, or its
// snapshot would hold back garbage collection for good.
func TestBusyCommitDoesNotLeakTransaction(t *testing.T) {
	n := single(t, 50*time.Millisecond)
	begin, _ := sql.Parse("BEGIN")
	commit, _ := sql.Parse("COMMIT")
	_, run := n.plan(begin, Request{})
	rep := n.do(context.Background(), run)
	if rep.err != nil {
		t.Fatal(rep.err)
	}
	release, finished := make(chan struct{}), make(chan struct{})
	n.post(context.Background(), func() {
		n.eng.Do(rep.id, func(*mvcc.Tx) ([]byte, error) { <-release; return nil, nil }, func([]byte, error) { close(finished) })
	})
	_, run = n.plan(commit, Request{Txn: rep.id})
	if got := n.do(context.Background(), run); got.err != engine.ErrBusy {
		t.Fatalf("got %v, want ErrBusy", got.err)
	}
	close(release)
	<-finished
	waitFor(t, "the abandoned transaction to end", func() bool { return n.Status().Transactions == 0 })
}

func TestDataDirectoryBelongsToOneNode(t *testing.T) {
	dir := t.TempDir()
	if err := claim(dir, 1); err != nil {
		t.Fatal(err)
	}
	if err := claim(dir, 1); err != nil {
		t.Fatalf("restart: %v", err)
	}
	if err := claim(dir, 2); err == nil {
		t.Fatal("node 2 opened node 1's data")
	}
}
