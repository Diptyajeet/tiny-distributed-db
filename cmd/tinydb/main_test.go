package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Diptyajeet/tiny-distributed-db/internal/client"
	"github.com/Diptyajeet/tiny-distributed-db/internal/server"
	"github.com/Diptyajeet/tiny-distributed-db/internal/sql"
)

// cluster is three real processes with real disks and sockets.
type cluster struct {
	t     *testing.T
	bin   string
	dir   string
	conf  string
	nodes []server.Member
	procs map[uint64]*exec.Cmd
}

func startCluster(t *testing.T) *cluster {
	t.Helper()
	c := &cluster{t: t, dir: t.TempDir(), procs: map[uint64]*exec.Cmd{}}
	c.bin = filepath.Join(c.dir, "tinydb")
	if runtime.GOOS == "windows" {
		c.bin += ".exe"
	}
	if out, err := exec.Command("go", "build", "-o", c.bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	var held []net.Listener
	port := func() string {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, l)
		return l.Addr().String()
	}
	for id := uint64(1); id <= 3; id++ {
		c.nodes = append(c.nodes, server.Member{ID: id, Raft: port(), HTTP: port()})
	}
	for _, l := range held {
		l.Close()
	}
	b, _ := json.Marshal(server.Cluster{Nodes: c.nodes})
	c.conf = filepath.Join(c.dir, "cluster.json")
	if err := os.WriteFile(c.conf, b, 0o644); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for id := range c.procs {
			c.kill(id)
		}
	})
	for _, m := range c.nodes {
		c.start(m.ID)
	}
	return c
}

func (c *cluster) start(id uint64) {
	c.t.Helper()
	log, err := os.OpenFile(filepath.Join(c.dir, fmt.Sprintf("node%d.log", id)), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		c.t.Fatal(err)
	}
	defer log.Close()
	p := exec.Command(c.bin, "start", "-config", c.conf, "-id", fmt.Sprint(id), "-data", filepath.Join(c.dir, fmt.Sprint("data", id)))
	p.Stdout, p.Stderr = log, log
	if err := p.Start(); err != nil {
		c.t.Fatal(err)
	}
	c.procs[id] = p
}

// kill ends a process with no chance to clean up.
func (c *cluster) kill(id uint64) {
	if p := c.procs[id]; p != nil {
		p.Process.Kill()
		p.Wait()
		delete(c.procs, id)
	}
}

func (c *cluster) addrs() (out []string) {
	for _, m := range c.nodes {
		out = append(out, m.HTTP)
	}
	return out
}

func (c *cluster) status(id uint64) *server.Status {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	s, err := client.Status(ctx, c.nodes[id-1].HTTP)
	if err != nil {
		return nil
	}
	return s
}

// wait polls with a deadline and reports the logs if it passes.
func (c *cluster) wait(what string, ok func() bool) {
	c.t.Helper()
	for end := time.Now().Add(30 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if ok() {
			return
		}
	}
	for _, m := range c.nodes {
		b, _ := os.ReadFile(filepath.Join(c.dir, fmt.Sprintf("node%d.log", m.ID)))
		c.t.Logf("node %d log:\n%s", m.ID, b)
	}
	c.t.Fatalf("timed out waiting for %s", what)
}

func (c *cluster) leader(not uint64) (id uint64) {
	c.t.Helper()
	c.wait("a leader", func() bool {
		for id = range c.procs {
			if s := c.status(id); s != nil && s.Role == "leader" && id != not {
				return true
			}
		}
		return false
	})
	return id
}

func TestKillLeaderDuringWrites(t *testing.T) {
	c := startCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	admin := client.New(c.addrs()...)
	mustExec := func(q string) *sql.Result {
		t.Helper()
		r, err := admin.Exec(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return r
	}
	mustExec("CREATE TABLE log (id INT PRIMARY KEY, worker INT)")
	mustExec("CREATE TABLE hits (worker INT PRIMARY KEY, n INT)")
	const workers = 6
	for w := range workers {
		mustExec(fmt.Sprintf("INSERT INTO hits VALUES (%d, 0)", w))
	}

	// Each worker inserts rows, and increments a counter that would drift if a
	// retried write were applied twice.
	var mu sync.Mutex
	acked := make([]int, workers)
	total := func() (n int) {
		mu.Lock()
		defer mu.Unlock()
		for _, a := range acked {
			n += a
		}
		return n
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			cl := client.New(c.addrs()...)
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := cl.Exec(ctx, "INSERT INTO log VALUES (?, ?)", sql.IntValue(int64(w*1_000_000+i)), sql.IntValue(int64(w))); err != nil {
					t.Errorf("worker %d insert %d: %v", w, i, err)
					return
				}
				if _, err := cl.Exec(ctx, "UPDATE hits SET n = n + 1 WHERE worker = ?", sql.IntValue(int64(w))); err != nil {
					t.Errorf("worker %d update %d: %v", w, i, err)
					return
				}
				mu.Lock()
				acked[w]++
				mu.Unlock()
			}
		})
	}
	progress := func(more int) {
		t.Helper()
		from := total()
		c.wait("writes to continue", func() bool { return total() >= from+more || t.Failed() })
	}
	progress(100)
	old := c.leader(0)
	c.kill(old)
	killed := time.Now()
	now := c.leader(old)
	t.Logf("killed leader %d; node %d took over after %v", old, now, time.Since(killed).Round(time.Millisecond))
	progress(100)
	c.start(old)
	progress(50)
	close(stop)
	wg.Wait()
	if t.Failed() {
		return
	}

	// Every acknowledged write exists exactly once.
	want := total()
	if n := mustExec("SELECT COUNT(*) FROM log").Rows[0][0].I; int(n) != want {
		t.Fatalf("%d rows, but %d inserts were acknowledged", n, want)
	}
	r := mustExec("SELECT worker, n FROM hits ORDER BY worker")
	for w, row := range r.Rows {
		if int(row[1].I) != acked[w] {
			t.Fatalf("worker %d: counter is %d after %d acknowledged increments", w, row[1].I, acked[w])
		}
	}
	c.wait("the restarted node to catch up", func() bool {
		a, b := c.status(old), c.status(c.leader(0))
		return a != nil && b != nil && a.Applied >= b.Commit
	})

	// Losing power everywhere must not lose anything either.
	for _, m := range c.nodes {
		c.kill(m.ID)
	}
	for _, m := range c.nodes {
		c.start(m.ID)
	}
	if n := mustExec("SELECT COUNT(*) FROM log").Rows[0][0].I; int(n) != want {
		t.Fatalf("%d rows after restarting every node, want %d", n, want)
	}

	// Two dead nodes leave no majority: refuse, do not guess.
	l := c.leader(0)
	for _, m := range c.nodes {
		if m.ID != l {
			c.kill(m.ID)
		}
	}
	short, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	if r, err := client.New(c.nodes[l-1].HTTP).Exec(short, "SELECT COUNT(*) FROM log"); err == nil {
		t.Fatalf("a node without a majority answered a read: %v", r.Rows)
	}
}

func TestShellAndAPI(t *testing.T) {
	c := startCluster(t)
	addr := strings.Join(c.addrs(), ",")
	tinydb := func(stdin string, args ...string) (string, int) {
		var out bytes.Buffer
		code := run(args, strings.NewReader(stdin), &out, &out)
		return out.String(), code
	}
	c.leader(0)
	out, code := tinydb(`
		CREATE TABLE t (id INT PRIMARY KEY, v TEXT); -- a comment; with a semicolon
		INSERT INTO t VALUES (1, 'a;b'), (2, NULL);
		BEGIN; UPDATE t SET v = 'gone' WHERE id = 1; ROLLBACK;
		BEGIN; UPDATE t SET v = 'kept' WHERE id = 2; COMMIT;
		SELECT * FROM t;`, "sql", "-addr", addr)
	if want := "id | v\n---+-----\n1  | a;b\n2  | kept\n(2 rows)\n"; code != 0 || !strings.HasSuffix(out, want) {
		t.Fatalf("exit %d, output:\n%s", code, out)
	}
	if out, code := tinydb("", "sql", "-addr", addr, "-c", "SELECT nope FROM t"); code != 1 || !strings.Contains(out, "line 1, column 8") {
		t.Fatalf("exit %d: %s", code, out)
	}
	if out, code := tinydb("", "status", "-addr", addr); code != 0 || strings.Count(out, "follower") != 2 || strings.Count(out, "leader") != 1 {
		t.Fatalf("exit %d:\n%s", code, out)
	}

	l := c.leader(0)
	follower := c.nodes[l%3].HTTP
	post := func(addr, contentType, body string) (*http.Response, map[string]any) {
		t.Helper()
		hc := http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		resp, err := hc.Post("http://"+addr+"/v1/sql", contentType, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		m := map[string]any{}
		json.NewDecoder(resp.Body).Decode(&m)
		return resp, m
	}
	resp, m := post(follower, "application/json", `{"sql":"SELECT 1"}`)
	if want := "http://" + c.nodes[l-1].HTTP + "/v1/sql"; resp.StatusCode != 307 || resp.Header.Get("Location") != want || m["code"] != "not_leader" {
		t.Fatalf("follower answered %d, Location %q, %v", resp.StatusCode, resp.Header.Get("Location"), m)
	}
	if resp, _ := post(c.nodes[l-1].HTTP, "text/plain", `{"sql":"DROP TABLE t"}`); resp.StatusCode != 415 {
		t.Fatalf("a cross-site style request got %d", resp.StatusCode)
	}
	if resp, m := post(c.nodes[l-1].HTTP, "application/json", `{"sql":"INSERT INTO t VALUES (?, ?)","args":[3,"x"]}`); resp.StatusCode != 200 || m["affected"] != 1.0 {
		t.Fatalf("%d %v", resp.StatusCode, m)
	}
	mresp, err := http.Get("http://" + c.nodes[l-1].HTTP + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer mresp.Body.Close()
	var buf bytes.Buffer
	buf.ReadFrom(mresp.Body)
	for _, want := range []string{"tinydb_raft_is_leader 1", "tinydb_raft_commit_index", "tinydb_raft_elections_won_total 1", `tinydb_request_seconds_count{kind="write"}`, "tinydb_storage_compactions_total"} {
		if !strings.Contains(buf.String(), want) {
			t.Errorf("metrics lack %q", want)
		}
	}
}

func TestSplitStatements(t *testing.T) {
	got, rest := splitStatements("a 'x;''y'; /* ; */ b;\n c -- ;\n d")
	if !slices.Equal(got, []string{"a 'x;''y'", "/* ; */ b"}) || rest != "\n c -- ;\n d" {
		t.Fatalf("%q %q", got, rest)
	}
	if got, rest := splitStatements("select 'open;"); len(got) != 0 || rest != "select 'open;" {
		t.Fatalf("%q %q", got, rest)
	}
}
