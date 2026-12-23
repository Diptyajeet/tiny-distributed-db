// Package client is a Go client that finds the leader and retries safely.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/Diptyajeet/tiny-distributed-db/internal/server"
	"github.com/Diptyajeet/tiny-distributed-db/internal/sql"
)

// Client is safe for concurrent use, but runs one request at a time, because a
// session's requests must be numbered in order. Use one per worker.
type Client struct {
	mu      sync.Mutex
	hc      *http.Client
	addrs   []string
	cur     int
	session uint64
	seq     uint64
	// Attempt bounds one HTTP request. The context bounds the whole call.
	Attempt time.Duration
}

func New(addrs ...string) *Client {
	return &Client{addrs: slices.Clone(addrs), Attempt: 3 * time.Second, hc: &http.Client{
		Transport:     &http.Transport{MaxIdleConnsPerHost: 2, IdleConnTimeout: time.Minute},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

// post makes one attempt and moves on to another node if this one cannot help.
func (c *Client) post(ctx context.Context, path string, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, c.Attempt)
	defer cancel()
	next := func() { c.cur = (c.cur + 1) % len(c.addrs) }
	unreachable := func(err error) error {
		next()
		return &server.Error{Message: err.Error(), Code: "unreachable", Retryable: true}
	}
	req, err := http.NewRequestWithContext(ctx, "POST", "http://"+c.addrs[c.cur]+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.hc.Do(req)
	if err != nil {
		return unreachable(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return unreachable(err)
	}
	if resp.StatusCode == http.StatusOK {
		return json.Unmarshal(b, out)
	}
	e := &server.Error{}
	if json.Unmarshal(b, e) != nil || e.Code == "" {
		return unreachable(fmt.Errorf("%s: unexpected response %s", c.addrs[c.cur], resp.Status))
	}
	switch {
	case e.Leader != "":
		i := slices.Index(c.addrs, e.Leader)
		if i < 0 {
			c.addrs = append(c.addrs, e.Leader)
			i = len(c.addrs) - 1
		}
		c.cur = i
	case e.Code == "not_leader" || e.Code == "timeout" || e.Code == "stopping":
		next()
	}
	return e
}

func retryable(err error) bool {
	var e *server.Error
	return errors.As(err, &e) && e.Retryable
}

// Code returns the server's error code, or "" for other errors.
func Code(err error) string {
	var e *server.Error
	if errors.As(err, &e) {
		return e.Code
	}
	return ""
}

func (c *Client) retry(ctx context.Context, again func(error) bool, fn func() error) error {
	for wait := 10 * time.Millisecond; ; wait = min(wait*2, 250*time.Millisecond) {
		err := fn()
		if err == nil || !again(err) {
			return err
		}
		if Code(err) == "not_leader" {
			var e *server.Error
			if errors.As(err, &e); e.Leader != "" {
				wait = 5 * time.Millisecond // we were told where to go
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w (last error: %w)", ctx.Err(), err)
		case <-time.After(wait):
		}
	}
}

// request fills in the session. The mutex is held.
func (c *Client) request(ctx context.Context, q *server.Request) error {
	if c.session == 0 {
		var out struct {
			Session uint64 `json:"session,string"`
		}
		if err := c.retry(ctx, retryable, func() error { return c.post(ctx, "/v1/session", struct{}{}, &out) }); err != nil {
			return err
		}
		c.session, c.seq = out.Session, 0
	}
	c.seq++
	q.Session, q.Seq = c.session, c.seq
	return nil
}

// Exec runs one statement in its own transaction. Until ctx ends it retries
// whatever is safe to retry, and never applies a write twice.
func (c *Client) Exec(ctx context.Context, query string, args ...sql.Value) (*sql.Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	q := server.Request{SQL: query, Args: args}
	if err := c.request(ctx, &q); err != nil {
		return nil, err
	}
	r := &sql.Result{}
	err := c.retry(ctx, retryable, func() error { return c.post(ctx, "/v1/sql", q, r) })
	if Code(err) == "no_session" {
		c.session = 0 // the next call registers again
	}
	if err != nil {
		return nil, err
	}
	return r, nil
}

// Tx is an open transaction. When any call returns a retryable error, the
// transaction is over and must be started again.
type Tx struct {
	c  *Client
	id uint64
}

func (c *Client) Begin(ctx context.Context) (*Tx, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out struct {
		Txn uint64 `json:"txn,string"`
	}
	err := c.retry(ctx, retryable, func() error { return c.post(ctx, "/v1/sql", server.Request{SQL: "BEGIN"}, &out) })
	return &Tx{c, out.Txn}, err
}

func (t *Tx) Exec(ctx context.Context, query string, args ...sql.Value) (*sql.Result, error) {
	t.c.mu.Lock()
	defer t.c.mu.Unlock()
	r := &sql.Result{}
	if err := t.c.post(ctx, "/v1/sql", server.Request{SQL: query, Args: args, Txn: t.id}, r); err != nil {
		return nil, err
	}
	return r, nil
}

// Commit keeps asking until it learns whether the transaction committed.
func (t *Tx) Commit(ctx context.Context) error {
	t.c.mu.Lock()
	defer t.c.mu.Unlock()
	q := server.Request{SQL: "COMMIT", Txn: t.id}
	if err := t.c.request(ctx, &q); err != nil {
		return err
	}
	unsure := func(err error) bool {
		switch Code(err) {
		case "conflict", "too_old", "aborted": // certainly not committed
			return false
		}
		return retryable(err)
	}
	return t.c.retry(ctx, unsure, func() error { return t.c.post(ctx, "/v1/sql", q, &sql.Result{}) })
}

func (t *Tx) Rollback(ctx context.Context) error {
	t.c.mu.Lock()
	defer t.c.mu.Unlock()
	return t.c.post(ctx, "/v1/sql", server.Request{SQL: "ROLLBACK", Txn: t.id}, &sql.Result{})
}

// Transact runs fn in a transaction, starting over after conflicts and leader
// changes. fn may therefore run several times.
func (c *Client) Transact(ctx context.Context, fn func(*Tx) error) error {
	return c.retry(ctx, retryable, func() error {
		tx, err := c.Begin(ctx)
		if err != nil {
			return err
		}
		if err := fn(tx); err != nil {
			if !retryable(err) {
				tx.Rollback(ctx)
			}
			return err
		}
		return tx.Commit(ctx)
	})
}

// Status asks one node about itself.
func Status(ctx context.Context, addr string) (*server.Status, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", "http://"+addr+"/v1/status", nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	s := &server.Status{}
	return s, json.NewDecoder(resp.Body).Decode(s)
}
