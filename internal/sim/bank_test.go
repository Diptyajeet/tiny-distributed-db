package sim

import (
	"errors"
	"fmt"
	"math/rand"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Diptyajeet/tiny-distributed-db/internal/engine"
	"github.com/Diptyajeet/tiny-distributed-db/internal/mvcc"
)

const (
	accounts = 8
	opening  = 100
)

func getInt(tx *mvcc.Tx, key string) (int, error) {
	v, ok, err := tx.Get([]byte(key))
	if err != nil || !ok {
		return 0, err
	}
	return strconv.Atoi(string(v))
}

func putInt(tx *mvcc.Tx, key string, v int) { tx.Put([]byte(key), []byte(strconv.Itoa(v))) }

func total(tx *mvcc.Tx) (sum, n int, err error) {
	err = tx.Scan([]byte("acct/"), []byte("acct0"), func(_, v []byte) (bool, error) {
		x, err := strconv.Atoi(string(v))
		sum += x
		n++
		return true, err
	})
	return
}

var bankStats struct{ transfers, audits, retries atomic.Int64 }

// bankRun moves money between accounts under faults. Every audit must see the
// same total, and each client's acknowledged transfers must each have happened
// exactly once.
func bankRun(seed int64, nodes int) *Cluster {
	setup := rand.New(rand.NewSource(^seed))
	c := New(Config{Seed: seed, Nodes: nodes, Net: RandomNetwork(setup), KeepEntries: uint64(10 + setup.Intn(100))})
	const faults = 8 * time.Second
	audits, live := 0, 0
	audit := func(tx *mvcc.Tx) ([]byte, error) {
		sum, n, err := total(tx)
		if err == nil && (n != accounts || sum != accounts*opening) {
			c.Fail("audit at version %d: %d accounts hold %d, want %d holding %d", tx.Snapshot, n, sum, accounts, accounts*opening)
		}
		return nil, err
	}
	type worker struct {
		cl   *Client
		done int
	}
	var workers []*worker
	start := func(w *worker) {
		counter := fmt.Sprintf("count/%d", len(workers))
		live++
		var loop func()
		next := func([]byte, error) {
			if c.now >= faults {
				live--
				return
			}
			c.After(time.Duration(c.Rand.Intn(60))*time.Millisecond, loop)
		}
		loop = func() {
			if c.Rand.Intn(4) == 0 {
				audits++
				if c.Rand.Intn(2) == 0 {
					w.cl.Exec(audit, next)
				} else { // the total must also hold across statements
					w.cl.Transact([]engine.Work{audit, audit}, nil, next)
				}
				return
			}
			p := c.Rand.Perm(accounts)
			from, to, amount := fmt.Sprintf("acct/%d", p[0]), fmt.Sprintf("acct/%d", p[1]), 1+c.Rand.Intn(20)
			take := func(tx *mvcc.Tx) ([]byte, error) {
				v, err := getInt(tx, from)
				putInt(tx, from, v-amount)
				return nil, err
			}
			give := func(tx *mvcc.Tx) ([]byte, error) {
				v, err := getInt(tx, to)
				putInt(tx, to, v+amount)
				n, err2 := getInt(tx, counter)
				putInt(tx, counter, n+1)
				return []byte("ok"), errors.Join(err, err2)
			}
			finish := func(r []byte, err error) {
				if err != nil || string(r) != "ok" {
					c.Fail("transfer: reply %q, %v", r, err)
				}
				w.done++
				next(nil, nil)
			}
			if c.Rand.Intn(2) == 0 {
				w.cl.Transact([]engine.Work{take, give}, []byte("ok"), finish)
				return
			}
			w.cl.Exec(func(tx *mvcc.Tx) ([]byte, error) {
				if _, err := take(tx); err != nil {
					return nil, err
				}
				return give(tx)
			}, finish)
		}
		w.cl.Register(loop)
	}
	boot := c.NewClient()
	boot.Register(func() {
		boot.Exec(func(tx *mvcc.Tx) ([]byte, error) {
			for i := range accounts {
				putInt(tx, fmt.Sprintf("acct/%d", i), opening)
			}
			return nil, nil
		}, func(_ []byte, err error) {
			if err != nil {
				c.Fail("setup: %v", err)
			}
			for range 4 {
				w := &worker{cl: c.NewClient()}
				start(w)
				workers = append(workers, w)
			}
		})
	})
	var gc func()
	gc = func() {
		for _, n := range c.Nodes {
			if n.Up() {
				n.E.GC()
				c.Process(n)
			}
		}
		c.After(300*time.Millisecond, gc)
	}
	c.After(0, gc)
	c.Nemesis(faults)
	c.Run(faults)
	if c.Err != nil {
		return c
	}
	c.Recover()
	if !c.RunUntil(60*time.Second, func() bool { return len(workers) > 0 && live == 0 }) {
		c.Fail("liveness: %d clients never finished after the cluster healed", live)
		return c
	}
	c.RunUntil(5*time.Second, func() bool { return false }) // let garbage collection go quiet
	c.CheckConverged(20 * time.Second)
	if c.Err != nil {
		return c
	}
	for _, n := range c.Nodes {
		tx := n.E.Store.Begin(n.R.Applied())
		audit(tx)
		for i, w := range workers {
			if got, err := getInt(tx, fmt.Sprintf("count/%d", i)); err != nil || got != w.done {
				c.Fail("node %d: client %d has %d acknowledged transfers but %d were applied (%v)", n.ID, i, w.done, got, err)
			}
		}
		tx.Release()
	}
	for _, w := range workers {
		bankStats.transfers.Add(int64(w.done))
		bankStats.retries.Add(int64(w.cl.Retries))
	}
	bankStats.audits.Add(int64(audits))
	return c
}

func TestBankSeeds(t *testing.T) {
	runSeeds(t, bankRun)
	t.Logf("%d transfers, %d audits, %d retries", bankStats.transfers.Load(), bankStats.audits.Load(), bankStats.retries.Load())
}
