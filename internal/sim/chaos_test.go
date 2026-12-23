package sim

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Diptyajeet/tiny-distributed-db/internal/engine"
	"github.com/Diptyajeet/tiny-distributed-db/internal/sql"
)

func TestLinearizabilityChecker(t *testing.T) {
	r := func(v int64, call, ret time.Duration) Op { return Op{Kind: OpRead, Result: v, Call: call, Return: ret} }
	w := func(v int64, call, ret time.Duration) Op { return Op{Kind: OpWrite, Arg: v, Call: call, Return: ret} }
	cas := func(old, v, res int64, call, ret time.Duration) Op {
		return Op{Kind: OpCAS, Old: old, Arg: v, Result: res, Call: call, Return: ret}
	}
	for _, c := range []struct {
		name string
		ops  []Op
		want bool
	}{
		{"sequential", []Op{w(1, 0, 1), r(1, 2, 3)}, true},
		{"stale read", []Op{w(1, 0, 1), r(0, 2, 3)}, false},
		{"concurrent read may see either", []Op{w(1, 0, 10), r(0, 1, 2), r(1, 3, 4)}, true},
		{"value goes back", []Op{w(1, 0, 10), r(1, 1, 2), r(0, 3, 4)}, false},
		{"unknown write seen later", []Op{w(1, 0, Never), r(0, 1, 2), r(1, 3, 4)}, true},
		{"unknown write flickers", []Op{w(1, 0, Never), r(1, 1, 2), r(0, 3, 4)}, false},
		{"two swaps from one value", []Op{cas(0, 1, 1, 0, 5), cas(0, 2, 1, 1, 6)}, false},
		{"one swap loses", []Op{cas(0, 1, 1, 0, 5), cas(0, 2, 0, 1, 6), r(1, 7, 8)}, true},
		{"lost write", []Op{w(1, 0, 1), w(2, 2, 3), r(1, 4, 5)}, false},
	} {
		if got := Linearizable(c.ops, 0); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

func mustParse(q string) sql.Stmt {
	st, err := sql.Parse(q)
	if err != nil {
		panic(err)
	}
	return st
}

// query prepares a statement with INT arguments.
func query(q string, args ...int64) engine.Work {
	var vs []sql.Value
	for _, a := range args {
		vs = append(vs, sql.IntValue(a))
	}
	return sql.Work(mustParse(q), vs)
}

func decode(b []byte) *sql.Result {
	r := &sql.Result{}
	if err := json.Unmarshal(b, r); err != nil {
		panic(err)
	}
	return r
}

var chaos struct{ transfers, registers, unknown, ddl, aborts atomic.Int64 }

const (
	registers = 3
	perAcct   = 1000
)

// chaosRun mixes everything at once: money transfers recorded in a ledger,
// linearizable registers, schema changes, garbage collection and faults.
func chaosRun(seed int64, nodes int) *Cluster {
	setup := rand.New(rand.NewSource(^seed))
	c := New(Config{Seed: seed, Nodes: nodes, Net: RandomNetwork(setup), KeepEntries: uint64(10 + setup.Intn(150))})
	const faults = 6 * time.Second
	live := 0
	history := make([][]Op, registers)
	transfers := 0
	var retries int

	// worker repeats one kind of action until the faults end.
	worker := func(action func(cl *Client, next func())) {
		live++
		cl := c.NewClient()
		var loop func()
		next := func() {
			if c.now >= faults {
				live--
				retries += cl.Retries
				return
			}
			c.After(time.Duration(c.Rand.Intn(80))*time.Millisecond, loop)
		}
		loop = func() { action(cl, next) }
		cl.Register(loop)
	}

	transfer := func(cl *Client, next func()) {
		p := c.Rand.Perm(accounts)
		from, to, amount := int64(p[0]), int64(p[1]), int64(1+c.Rand.Intn(50))
		id := int64(cl.Session)<<20 | int64(cl.Seq+1)
		cl.Transact([]engine.Work{
			query("UPDATE acct SET bal = bal - ? WHERE id = ?", amount, from),
			query("INSERT INTO ledger VALUES (?, ?, ?, ?)", id, from, to, amount),
			query("UPDATE acct SET bal = bal + ? WHERE id = ?", amount, to),
		}, nil, func(_ []byte, err error) {
			if err != nil {
				c.Fail("transfer %d: %v", id, err) // a duplicate key means it ran twice
			}
			transfers++
			next()
		})
	}
	register := func(cl *Client, next func()) {
		k := c.Rand.Intn(registers)
		op := Op{Kind: OpKind(c.Rand.Intn(3)), Arg: int64(c.Rand.Intn(5)), Old: int64(c.Rand.Intn(5)), Call: c.now}
		var w engine.Work
		switch op.Kind {
		case OpRead:
			w = query("SELECT v FROM reg WHERE k = ?", int64(k))
		case OpWrite:
			w = query("UPDATE reg SET v = ? WHERE k = ?", op.Arg, int64(k))
		case OpCAS:
			w = query("UPDATE reg SET v = ? WHERE k = ? AND v = ?", op.Arg, int64(k), op.Old)
		}
		done := func(b []byte, err error) {
			defer next()
			op.Return = c.now
			switch {
			case errors.Is(err, ErrTimeout) || errors.Is(err, engine.ErrUnknown):
				op.Return = Never
				chaos.unknown.Add(1)
			case transient(err):
				cl.another(err)
				return // certainly had no effect
			case err != nil:
				c.Fail("register: %v", err)
				return
			case op.Kind == OpRead:
				op.Result = decode(b).Rows[0][0].I
			default:
				op.Result = int64(decode(b).Affected)
			}
			if op.Return == Never {
				cl.another(err)
			}
			history[k] = append(history[k], op)
		}
		if c.Rand.Intn(3) == 0 {
			// A naive client tries once with no session, so its writes can
			// stay unresolved and surface later.
			cl.Call(func(e *engine.Engine, d engine.Done) { e.Exec(engine.Request{}, w, d) }, done)
		} else {
			cl.Exec(w, done)
		}
	}
	round := 0
	schema := func(cl *Client, next func()) {
		round++
		var q string
		switch round % 4 {
		case 1:
			q = fmt.Sprintf("CREATE INDEX ledger_%d ON ledger (%s)", round, []string{"src", "dst, amt", "amt"}[c.Rand.Intn(3)])
		case 2:
			q = "CREATE TABLE scratch (id INT PRIMARY KEY, v INT UNIQUE)"
		case 3:
			q = "INSERT INTO scratch VALUES (1, 10), (2, 20), (3, NULL)"
		case 0:
			q = "DROP TABLE scratch"
		}
		cl.Exec(query(q), func(_ []byte, err error) {
			if err != nil && !transient(err) {
				c.Fail("%s: %v", q, err)
			} else if transient(err) { // a busy table can starve an index build
				round--
			}
			chaos.ddl.Add(1)
			c.After(300*time.Millisecond, next)
		})
	}
	audit := func(cl *Client, next func()) {
		cl.Exec(query("SELECT COUNT(*), SUM(bal) FROM acct"), func(b []byte, err error) {
			if err != nil {
				c.Fail("audit: %v", err)
			} else if row := decode(b).Rows[0]; row[0].I != accounts || row[1].I != accounts*perAcct {
				c.Fail("audit: %d accounts hold %d", row[0].I, row[1].I)
			}
			next()
		})
	}

	boot := c.NewClient()
	ready := false
	boot.Register(func() {
		steps := []string{"CREATE TABLE acct (id INT PRIMARY KEY, bal INT NOT NULL)", "CREATE TABLE ledger (id INT PRIMARY KEY, src INT, dst INT, amt INT)",
			"CREATE TABLE reg (k INT PRIMARY KEY, v INT)", "INSERT INTO reg VALUES (0, 0), (1, 0), (2, 0)"}
		for i := range accounts {
			steps = append(steps, fmt.Sprintf("INSERT INTO acct VALUES (%d, %d)", i, perAcct))
		}
		var step func(i int)
		step = func(i int) {
			if i < len(steps) {
				boot.Exec(query(steps[i]), func(_ []byte, err error) {
					if err != nil {
						c.Fail("%s: %v", steps[i], err)
					}
					step(i + 1)
				})
				return
			}
			ready = true
			for range 3 {
				worker(transfer)
			}
			for range 4 {
				worker(register)
			}
			worker(schema)
			worker(audit)
		}
		step(0)
	})
	var gc func()
	gc = func() {
		for _, n := range c.Nodes {
			if n.Up() {
				n.E.GC()
				c.Process(n)
			}
		}
		c.After(400*time.Millisecond, gc)
	}
	c.After(0, gc)
	c.Nemesis(faults)
	c.Run(faults)
	if c.Err != nil {
		return c
	}
	c.Recover()
	if !c.RunUntil(60*time.Second, func() bool { return ready && live == 0 }) {
		c.Fail("liveness: %d clients never finished", live)
		return c
	}
	c.RunUntil(5*time.Second, func() bool { return false })
	c.CheckConverged(20 * time.Second)
	if c.Err != nil {
		return c
	}
	for k, h := range history {
		if !Linearizable(h, 0) {
			c.Fail("register %d: no order of its %d operations is linearizable: %+v", k, len(h), h)
		}
		chaos.registers.Add(int64(len(h)))
	}
	checkBooks(c, transfers)
	chaos.transfers.Add(int64(transfers))
	chaos.aborts.Add(int64(retries))
	return c
}

// checkBooks replays the ledger and compares it with the balances, then checks
// every index on the ledger against its rows.
func checkBooks(c *Cluster, transfers int) {
	n := c.Leader()
	run := func(q string) *sql.Result {
		tx := n.E.Store.Begin(n.R.Applied())
		defer tx.Release()
		r, err := sql.Run(tx, mustParse(q), nil)
		if err != nil {
			c.Fail("%s: %v", q, err)
			return &sql.Result{}
		}
		return r
	}
	bal := make([]int64, accounts)
	for i := range bal {
		bal[i] = perAcct
	}
	rows := run("SELECT src, dst, amt FROM ledger").Rows
	if len(rows) != transfers {
		c.Fail("%d transfers were acknowledged but the ledger has %d", transfers, len(rows))
	}
	for _, r := range rows {
		bal[r[0].I] -= r[2].I
		bal[r[1].I] += r[2].I
	}
	for _, r := range run("SELECT id, bal FROM acct").Rows {
		if bal[r[0].I] != r[1].I {
			c.Fail("account %d holds %d but its ledger says %d", r[0].I, r[1].I, bal[r[0].I])
		}
	}
	for _, col := range []string{"src", "dst", "amt"} {
		// The first form can use an index, and "+ 0" forces a full scan.
		fast, slow := int64(0), run("SELECT COUNT(*) FROM ledger WHERE "+col+" + 0 >= 3").Rows
		if r := run("SELECT COUNT(*) FROM ledger WHERE " + col + " >= 3").Rows; len(r) == 1 && len(slow) == 1 {
			if fast = r[0][0].I; fast != slow[0][0].I {
				c.Fail("an index on ledger.%s finds %d rows, a full scan %d", col, fast, slow[0][0].I)
			}
		}
	}
}

func TestChaosSeeds(t *testing.T) {
	runSeeds(t, chaosRun)
	t.Logf("%d transfers, %d register operations (%d with unknown outcome), %d schema changes, %d retries",
		chaos.transfers.Load(), chaos.registers.Load(), chaos.unknown.Load(), chaos.ddl.Load(), chaos.aborts.Load())
}

// Seeds that once failed stay here for good. 841 and 697 ran a transfer twice,
// because a replaced commit probe was reported as an aborted transaction.
func TestChaosRegressionSeeds(t *testing.T) {
	for _, r := range []struct {
		seed  int64
		nodes int
	}{{841, 3}, {697, 3}} {
		if c := chaosRun(r.seed, r.nodes); c.Err != nil {
			t.Errorf("seed %d, %d nodes: %v\nreplay with:\n  go test ./internal/sim -run '^TestChaosSeeds$' -seed=%d -nodes=%d", r.seed, r.nodes, c.Err, r.seed, r.nodes)
		}
	}
}
