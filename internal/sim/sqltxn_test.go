package sim

import (
	"errors"
	"testing"
	"time"

	"github.com/Diptyajeet/tiny-distributed-db/internal/engine"
	"github.com/Diptyajeet/tiny-distributed-db/internal/mvcc"
	"github.com/Diptyajeet/tiny-distributed-db/internal/sql"
)

// sqlCluster starts a cluster holding table t with rows (1, 1) and (2, 2).
// do runs a statement, in transaction id unless that is 0.
func sqlCluster(t *testing.T) (c *Cluster, l *Node, do func(id uint64, q string) *sql.Result) {
	c, l = engineCluster(t)
	do = func(id uint64, q string) *sql.Result {
		t.Helper()
		o := c.call(l, func(e *engine.Engine, d engine.Done) {
			if id == 0 {
				e.Exec(engine.Request{}, query(q), d)
			} else {
				e.Do(id, query(q), d)
			}
		})
		if !o.ok || o.err != nil {
			t.Fatalf("%s: %+v", q, o)
		}
		return decode(o.reply)
	}
	do(0, "CREATE TABLE t (id INT PRIMARY KEY, v INT)")
	do(0, "INSERT INTO t VALUES (1, 1), (2, 2)")
	return c, l, do
}

// Each statement reads the row the other writes. Snapshot isolation alone lets
// them swap the two values, which no serial order can do.
func TestSingleStatementsHaveNoWriteSkew(t *testing.T) {
	c, l, do := sqlCluster(t)
	var a, b outcome
	l.E.Exec(engine.Request{}, query("UPDATE t SET v = 2 WHERE v = 1"), a.done)
	l.E.Exec(engine.Request{}, query("UPDATE t SET v = 1 WHERE v = 2"), b.done)
	c.Process(l)
	c.RunUntil(2*time.Second, func() bool { return a.ok && b.ok })
	if !a.ok || !b.ok || a.err != nil || b.err != nil {
		t.Fatalf("%+v %+v", a, b)
	}
	r := do(0, "SELECT v FROM t ORDER BY id").Rows
	if r[0][0].I != r[1][0].I {
		t.Fatalf("v is %d and %d, but one statement must see the other's result", r[0][0].I, r[1][0].I)
	}
}

// A row that commits while an open transaction builds an index would be missing
// from that index.
func TestCreateIndexConflictsWithConcurrentInsert(t *testing.T) {
	for _, q := range []string{"CREATE INDEX byv ON t (v)", "DROP TABLE t"} {
		c, l, do := sqlCluster(t)
		id := c.mustBegin(t, l)
		do(id, q)
		do(0, "INSERT INTO t VALUES (3, 3)")
		o := c.call(l, func(e *engine.Engine, d engine.Done) { e.Commit(id, engine.Request{}, nil, d) })
		if !errors.Is(o.err, mvcc.ErrConflict) {
			t.Fatalf("%s: %+v, want a conflict", q, o)
		}
	}
}
