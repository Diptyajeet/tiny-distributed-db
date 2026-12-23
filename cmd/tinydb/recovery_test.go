package main

import (
	"context"
	"flag"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Diptyajeet/tiny-distributed-db/internal/client"
	"github.com/Diptyajeet/tiny-distributed-db/internal/sql"
)

var measureFlag = flag.Bool("measure", false, "measure recovery times (see docs/BENCHMARKS.md)")

// TestMeasureRecovery kills real processes and times how long writes and reads
// are unavailable. It is a benchmark, so it runs only with -measure.
func TestMeasureRecovery(t *testing.T) {
	if !*measureFlag {
		t.Skip("run with -measure")
	}
	c := startCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	cl := client.New(c.addrs()...)
	cl.Attempt = 250 * time.Millisecond // notice a dead leader quickly
	exec := func(q string) {
		t.Helper()
		if _, err := cl.Exec(ctx, q); err != nil {
			t.Fatalf("%.60s: %v", q, err)
		}
	}
	report := func(what string, ds []time.Duration) {
		slices.Sort(ds)
		t.Logf("%-46s %2d runs  min %-7v median %-7v max %v", what, len(ds),
			ds[0].Round(time.Millisecond), ds[len(ds)/2].Round(time.Millisecond), ds[len(ds)-1].Round(time.Millisecond))
	}
	exec("CREATE TABLE t (id INT PRIMARY KEY, pad TEXT)")

	var failover []time.Duration
	for i := range 15 {
		exec(fmt.Sprintf("INSERT INTO t VALUES (%d, 'before')", -2*i-1))
		l := c.leader(0)
		c.kill(l)
		at := time.Now()
		exec(fmt.Sprintf("INSERT INTO t VALUES (%d, 'after')", -2*i-2))
		failover = append(failover, time.Since(at))
		c.start(l)
		c.wait("the node to catch up", func() bool {
			a, b := c.status(l), c.status(c.leader(0))
			return a != nil && b != nil && a.Applied >= b.Commit
		})
	}
	report("leader killed, until the next write succeeds", failover)

	loaded := 0
	for _, rows := range []int{10_000, 100_000} {
		for ; loaded < rows; loaded += 500 {
			var b strings.Builder
			for i := range 500 {
				fmt.Fprintf(&b, ", (%d, '%0100d')", loaded+i, 7)
			}
			exec("INSERT INTO t VALUES " + b.String()[2:])
		}
		var restart []time.Duration
		for range 7 {
			for _, m := range c.nodes {
				c.kill(m.ID)
			}
			at := time.Now()
			for _, m := range c.nodes {
				c.start(m.ID)
			}
			r, err := cl.Exec(ctx, "SELECT pad FROM t WHERE id = ?", sql.IntValue(int64(rows-1)))
			if err != nil || len(r.Rows) != 1 {
				t.Fatalf("the last row is gone: %v %v", r, err)
			}
			restart = append(restart, time.Since(at))
		}
		report(fmt.Sprintf("all nodes killed, until a read (%d rows)", rows), restart)
	}
}
