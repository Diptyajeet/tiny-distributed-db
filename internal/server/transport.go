package server

import (
	"bufio"
	"encoding/gob"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/Diptyajeet/tiny-distributed-db/internal/raft"
)

// transport sends Raft messages over TCP. Each node dials every other node and
// uses that connection only for sending. Delivery is best effort: Raft handles
// loss, so a full queue or a broken connection simply drops messages.
type transport struct {
	id      uint64
	print   uint64
	ln      net.Listener
	peers   map[uint64]*peer
	deliver func(raft.Message)
	logf    func(string, ...any)

	mu     sync.Mutex
	conns  map[net.Conn]struct{}
	closed chan struct{}
	wg     sync.WaitGroup
}

type peer struct {
	id    uint64
	addr  string
	queue chan raft.Message
}

const protocolVersion = 1

type hello struct {
	Version, From, To, Cluster uint64
}

var errPeer = errors.New("transport: bad peer")

func newTransport(ln net.Listener, id uint64, c *Cluster, deliver func(raft.Message), logf func(string, ...any)) *transport {
	t := &transport{id: id, print: c.fingerprint(), ln: ln, peers: map[uint64]*peer{}, deliver: deliver, logf: logf,
		conns: map[net.Conn]struct{}{}, closed: make(chan struct{})}
	for _, m := range c.Nodes {
		if m.ID != id {
			t.peers[m.ID] = &peer{m.ID, m.Raft, make(chan raft.Message, 1024)}
		}
	}
	return t
}

func (t *transport) start() {
	t.wg.Go(t.accept)
	for _, p := range t.peers {
		t.wg.Go(func() { t.dial(p) })
	}
}

func (t *transport) send(m raft.Message) {
	select {
	case t.peers[m.To].queue <- m:
	default: // the peer is slow or down
	}
}

func (t *transport) track(c net.Conn) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	select {
	case <-t.closed:
		c.Close()
		return false
	default:
	}
	t.conns[c] = struct{}{}
	return true
}

func (t *transport) untrack(c net.Conn) {
	c.Close()
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.conns, c)
}

func (t *transport) accept() {
	for {
		c, err := t.ln.Accept()
		if err != nil {
			select {
			case <-t.closed:
				return
			case <-time.After(50 * time.Millisecond): // for example, out of file descriptors
				continue
			}
		}
		if t.track(c) {
			t.wg.Go(func() {
				defer t.untrack(c)
				if err := t.receive(c); errors.Is(err, errPeer) {
					t.logf("rejected connection from %s: %v", c.RemoteAddr(), err)
				}
			})
		}
	}
}

func (t *transport) receive(c net.Conn) error {
	dec := gob.NewDecoder(bufio.NewReader(c))
	c.SetReadDeadline(time.Now().Add(10 * time.Second))
	var h hello
	if err := dec.Decode(&h); err != nil {
		return err
	}
	switch {
	case h.Version != protocolVersion:
		return fmt.Errorf("%w: protocol version %d, want %d", errPeer, h.Version, protocolVersion)
	case h.Cluster != t.print:
		return fmt.Errorf("%w: node %d has a different cluster membership", errPeer, h.From)
	case h.To != t.id || t.peers[h.From] == nil:
		return fmt.Errorf("%w: message from node %d for node %d reached node %d", errPeer, h.From, h.To, t.id)
	}
	c.SetReadDeadline(time.Time{})
	for {
		var m raft.Message
		if err := dec.Decode(&m); err != nil {
			return err
		}
		if m.From != h.From || m.To != t.id {
			return fmt.Errorf("%w: node %d sent a message as node %d", errPeer, h.From, m.From)
		}
		t.deliver(m)
	}
}

func (t *transport) dial(p *peer) {
	for wait := 50 * time.Millisecond; ; wait = min(wait*2, time.Second) {
		c, err := net.DialTimeout("tcp", p.addr, 2*time.Second)
		if err == nil && t.track(c) {
			start := time.Now()
			err = t.stream(c, p)
			t.untrack(c)
			if time.Since(start) > time.Second {
				wait = 50 * time.Millisecond
			}
		}
		// Whatever queued up while disconnected is stale by now.
		for len(p.queue) > 0 {
			<-p.queue
		}
		select {
		case <-t.closed:
			return
		case <-time.After(wait):
		}
	}
}

func (t *transport) stream(c net.Conn, p *peer) error {
	w := bufio.NewWriterSize(c, 64<<10)
	enc := gob.NewEncoder(w)
	// The other side never writes, so a finished read means it has gone.
	gone := make(chan struct{})
	t.wg.Go(func() {
		c.Read(make([]byte, 1))
		close(gone)
	})
	c.SetWriteDeadline(time.Now().Add(10 * time.Second))
	if err := enc.Encode(hello{protocolVersion, t.id, p.id, t.print}); err != nil {
		return err
	}
	for {
		if len(p.queue) == 0 {
			if err := w.Flush(); err != nil {
				return err
			}
		}
		select {
		case m := <-p.queue:
			// Long enough for a large snapshot on a slow link.
			c.SetWriteDeadline(time.Now().Add(60 * time.Second))
			if err := enc.Encode(&m); err != nil {
				return err
			}
		case <-gone:
			return net.ErrClosed
		case <-t.closed:
			return net.ErrClosed
		}
	}
}

func (t *transport) close() {
	t.mu.Lock()
	close(t.closed)
	t.ln.Close()
	for c := range t.conns {
		c.Close()
	}
	t.mu.Unlock()
	t.wg.Wait()
}
