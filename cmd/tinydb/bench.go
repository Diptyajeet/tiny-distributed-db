package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/Diptyajeet/tiny-distributed-db/internal/client"
	"github.com/Diptyajeet/tiny-distributed-db/internal/sql"
)

func bench(args []string, _ io.Reader, out io.Writer) error {
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	addr := addrFlag(fs)
	mode := fs.String("mode", "write", "write (one-row INSERT), read (primary key SELECT) or txn (two-row transfer)")
	workers := fs.Int("clients", 16, "concurrent clients")
	length := fs.Duration("duration", 10*time.Second, "how long to measure")
	rows := fs.Int("rows", 1000, "rows in the table for read and txn")
	if err := fs.Parse(args); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), *length+2*time.Minute)
	defer cancel()
	c := client.New(split(*addr)...)
	for _, q := range []string{"DROP TABLE IF EXISTS tinydb_bench", "CREATE TABLE tinydb_bench (id INT PRIMARY KEY, v INT, pad TEXT)"} {
		if _, err := c.Exec(ctx, q); err != nil {
			return err
		}
	}
	pad := sql.TextValue(fmt.Sprintf("%0100d", 7))
	if *mode != "write" {
		err := c.Transact(ctx, func(tx *client.Tx) error {
			for i := range *rows {
				if _, err := tx.Exec(ctx, "INSERT INTO tinydb_bench VALUES (?, 1000, ?)", sql.IntValue(int64(i)), pad); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	retries := make([]int, *workers)
	op := func(c *client.Client, w, i int) error {
		id := func() sql.Value { return sql.IntValue(rand.Int64N(int64(*rows))) }
		switch *mode {
		case "write":
			_, err := c.Exec(ctx, "INSERT INTO tinydb_bench VALUES (?, ?, ?)", sql.IntValue(int64(w)<<32|int64(i)), sql.IntValue(int64(i)), pad)
			return err
		case "read":
			r, err := c.Exec(ctx, "SELECT v FROM tinydb_bench WHERE id = ?", id())
			if err == nil && len(r.Rows) != 1 {
				err = fmt.Errorf("read returned %d rows", len(r.Rows))
			}
			return err
		case "txn":
			tries := 0
			err := c.Transact(ctx, func(tx *client.Tx) error {
				tries++
				if _, err := tx.Exec(ctx, "UPDATE tinydb_bench SET v = v - 1 WHERE id = ?", id()); err != nil {
					return err
				}
				_, err := tx.Exec(ctx, "UPDATE tinydb_bench SET v = v + 1 WHERE id = ?", id())
				return err
			})
			retries[w] += tries - 1
			return err
		}
		return fmt.Errorf("unknown mode %q", *mode)
	}
	var mu sync.Mutex
	var all []time.Duration
	var failed error
	var wg sync.WaitGroup
	start := time.Now()
	for w := range *workers {
		wg.Go(func() {
			c := client.New(split(*addr)...)
			var mine []time.Duration
			var err error
			for i := 0; time.Since(start) < *length && err == nil; i++ {
				t := time.Now()
				if err = op(c, w, i); err == nil {
					mine = append(mine, time.Since(t))
				}
			}
			mu.Lock()
			defer mu.Unlock()
			all = append(all, mine...)
			if err != nil {
				failed = err
			}
		})
	}
	wg.Wait()
	took := time.Since(start)
	if failed != nil {
		return failed
	}
	slices.Sort(all)
	at := func(p float64) time.Duration { return all[int(p*float64(len(all)-1))].Round(10 * time.Microsecond) }
	fmt.Fprintf(out, "%-5s  clients %-3d  %8.0f ops/s   p50 %-9v p95 %-9v p99 %-9v max %v\n", *mode, *workers, float64(len(all))/took.Seconds(), at(.5), at(.95), at(.99), at(1))
	if *mode == "txn" {
		n := 0
		for _, r := range retries {
			n += r
		}
		fmt.Fprintf(out, "       %d of %d transactions needed a retry\n", n, len(all))
		r, err := c.Exec(ctx, "SELECT SUM(v) FROM tinydb_bench")
		if err != nil {
			return err
		}
		if got := r.Rows[0][0].I; got != int64(*rows)*1000 {
			return fmt.Errorf("the total is %d, want %d: money was lost", got, *rows*1000)
		}
	}
	_, err := c.Exec(ctx, "DROP TABLE tinydb_bench")
	return err
}
