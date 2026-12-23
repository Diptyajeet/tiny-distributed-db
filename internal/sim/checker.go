package sim

import (
	"bytes"
	"fmt"
	"hash/fnv"
	"time"

	"github.com/Diptyajeet/tiny-distributed-db/internal/raft"
	"github.com/Diptyajeet/tiny-distributed-db/internal/replica"
	"github.com/Diptyajeet/tiny-distributed-db/internal/storage"
)

// checker sees every node at once, which no real node can, and verifies the
// Raft paper's safety properties after every step.
type checker struct {
	c *Cluster

	leaders   map[uint64]uint64 // term -> leader
	written   map[pos]record    // every entry ever stored anywhere
	committed []record          // committed[i] is the entry at index i+1
	results   map[uint64]string // index -> state machine result
	sentTerm  map[uint64]uint64 // highest term each node has revealed
	wasLeader map[uint64]uint64 // node -> last term checked as leader
}

type pos struct{ index, term uint64 }

type record struct {
	term, prevTerm uint64
	data           []byte
}

func newChecker(c *Cluster) *checker {
	return &checker{c: c, leaders: map[uint64]uint64{}, written: map[pos]record{}, results: map[uint64]string{},
		sentTerm: map[uint64]uint64{}, wasLeader: map[uint64]uint64{}}
}

// entry checks log matching. If every stored (index, term) always has the same
// data and the same predecessor term, then by induction two logs that agree at
// one position agree on everything before it.
func (k *checker) entry(n *Node, e raft.Entry) {
	prev, ok := n.R.Term(e.Index - 1)
	rec := record{e.Term, prev, e.Data}
	p := pos{e.Index, e.Term}
	if old, seen := k.written[p]; !seen {
		k.written[p] = rec
	} else if !bytes.Equal(old.data, rec.data) || ok && old.prevTerm != rec.prevTerm {
		k.c.Fail("log matching: node %d stores a different entry at index %d term %d", n.ID, e.Index, e.Term)
	}
	// A stale node may hold a different uncommitted entry at an index that was
	// committed elsewhere, but never at one it knows to be committed itself.
	if i := int(e.Index); e.Index <= n.R.Status().Commit && i <= len(k.committed) && k.committed[i-1].term != e.Term {
		k.c.Fail("node %d replaces committed entry %d (term %d) with term %d", n.ID, e.Index, k.committed[i-1].term, e.Term)
	}
}

func (k *checker) ready(n *Node, rd *raft.Ready) {
	for _, e := range rd.Entries {
		k.entry(n, e)
	}
	for _, e := range rd.Committed {
		k.commit(n, e)
	}
}

func (k *checker) commit(n *Node, e raft.Entry) {
	switch i := int(e.Index); {
	case i <= len(k.committed):
		if old := k.committed[i-1]; old.term != e.Term || !bytes.Equal(old.data, e.Data) {
			k.c.Fail("state machine safety: node %d commits a different entry at %d", n.ID, e.Index)
		}
	case i == len(k.committed)+1:
		k.committed = append(k.committed, record{term: e.Term, data: e.Data})
	default:
		k.c.Fail("node %d commits %d before anything committed %d", n.ID, e.Index, len(k.committed)+1)
	}
}

func (k *checker) sent(m raft.Message) {
	if m.Type != raft.MsgPreVote && m.Type != raft.MsgPreVoteResp {
		k.sentTerm[m.From] = max(k.sentTerm[m.From], m.Term)
	}
}

func (k *checker) restarted(n *Node) {
	if t := n.R.Status().Term; t < k.sentTerm[n.ID] {
		k.c.Fail("node %d forgot term %d after a restart and is back at %d", n.ID, k.sentTerm[n.ID], t)
	}
	delete(k.wasLeader, n.ID)
	for _, e := range n.R.Entries() {
		k.entry(n, e)
	}
}

func (k *checker) processed(n *Node, out replica.Output) {
	for _, a := range out.Applied {
		r := fmt.Sprintf("%+v", a.Result)
		if old, ok := k.results[a.Index]; ok && old != r {
			k.c.Fail("determinism: node %d got %q applying %d, another node got %q", n.ID, r, a.Index, old)
		}
		k.results[a.Index] = r
	}
	s := n.R.Status()
	if s.Role != raft.Leader || k.wasLeader[n.ID] == s.Term {
		return
	}
	k.wasLeader[n.ID] = s.Term
	k.c.Logf("node %d leads term %d", n.ID, s.Term)
	if other, ok := k.leaders[s.Term]; ok && other != n.ID {
		k.c.Fail("election safety: nodes %d and %d both lead term %d", other, n.ID, s.Term)
	}
	k.leaders[s.Term] = n.ID
	// Leader completeness: a new leader already holds every committed entry.
	if s.Last < uint64(len(k.committed)) {
		k.c.Fail("leader completeness: node %d leads term %d with last index %d but %d is committed", n.ID, s.Term, s.Last, len(k.committed))
		return
	}
	for i := s.First; i <= uint64(len(k.committed)); i++ {
		if t, _ := n.R.Term(i); t != k.committed[i-1].term {
			k.c.Fail("leader completeness: node %d leads term %d without committed entry %d", n.ID, s.Term, i)
			return
		}
	}
}

// Committed returns how many log entries are known to be committed.
func (c *Cluster) Committed() uint64 { return uint64(len(c.check.committed)) }

// Digest hashes all state machine data on a node.
func (n *Node) Digest() (uint64, error) {
	it, err := n.R.DB().NewIter(storage.IterOptions{Lower: []byte{replica.DataPrefix}, Upper: []byte{replica.DataPrefix + 1}})
	if err != nil {
		return 0, err
	}
	h := fnv.New64a()
	for it.First(); it.Valid(); it.Next() {
		fmt.Fprintf(h, "%d %d ", len(it.Key()), len(it.Value()))
		h.Write(it.Key())
		h.Write(it.Value())
	}
	return h.Sum64(), it.Close()
}

// CheckConverged waits for every node to apply everything and verifies that
// all of them hold identical data. Call Recover first.
func (c *Cluster) CheckConverged(limit time.Duration) {
	same := func() bool {
		l := c.Leader()
		if l == nil {
			return false
		}
		s := l.R.Status()
		if t, _ := l.R.Term(s.Last); t != s.Term {
			return false
		}
		for _, n := range c.Nodes {
			if n.R.Applied() != s.Last {
				return false
			}
		}
		return true
	}
	if !c.RunUntil(limit, same) {
		c.Fail("liveness: the healed cluster did not converge within %v", limit)
		return
	}
	var want uint64
	for i, n := range c.Nodes {
		d, err := n.Digest()
		if err != nil {
			c.Fail("digest: %v", err)
		}
		if i == 0 {
			want = d
		} else if d != want {
			c.Fail("node %d holds different data from node 1 after applying the same log", n.ID)
		}
	}
}
