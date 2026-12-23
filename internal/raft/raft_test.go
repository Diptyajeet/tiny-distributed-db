package raft

import (
	"fmt"
	"testing"
)

func ents(first uint64, terms ...uint64) (out []Entry) {
	for i, t := range terms {
		out = append(out, Entry{Index: first + uint64(i), Term: t, Data: []byte(fmt.Sprint(t))})
	}
	return
}

func node(id uint64, peers int, term uint64, log []Entry) *Node {
	c := Config{ID: id, Rand: func(int) int { return 0 }, HardState: HardState{Term: term}, Entries: log}
	for i := range peers {
		c.Peers = append(c.Peers, uint64(i+1))
	}
	return New(c)
}

// flush performs the caller's side of Ready and returns it.
func flush(n *Node) Ready {
	rd := n.Ready()
	n.Persisted()
	return rd
}

func find(t *testing.T, msgs []Message, typ MsgType, to uint64) Message {
	t.Helper()
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].Type == typ && msgs[i].To == to {
			return msgs[i]
		}
	}
	t.Fatalf("no %v to node %d in %+v", typ, to, msgs)
	return Message{}
}

// elect makes n leader using votes from the given peers.
func elect(t *testing.T, n *Node, voters ...uint64) {
	t.Helper()
	n.Campaign()
	for _, typ := range []MsgType{MsgPreVoteResp, MsgVoteResp} {
		term := n.term
		if typ == MsgPreVoteResp {
			term++
		}
		for _, v := range voters {
			n.Step(Message{Type: typ, From: v, To: n.id, Term: term})
		}
	}
	if n.role != Leader {
		t.Fatalf("node %d is %v, want leader", n.id, n.role)
	}
}

// Figure 8 of the Raft paper: an entry from an old term that reaches a
// majority can still be overwritten, so it must not be treated as committed.
func TestOldTermEntryIsNotCommittedByCounting(t *testing.T) {
	n := node(1, 5, 3, ents(1, 1, 2))
	elect(t, n, 2, 3)
	flush(n)
	for _, id := range []uint64{2, 3} {
		n.Step(Message{Type: MsgAppResp, From: id, To: 1, Term: 4, Index: 2})
	}
	if c := n.Status().Commit; c != 0 {
		t.Fatalf("commit = %d: an entry from term 2 was committed by counting in term 4", c)
	}
	for _, id := range []uint64{2, 3} {
		n.Step(Message{Type: MsgAppResp, From: id, To: 1, Term: 4, Index: 3})
	}
	if c := n.Status().Commit; c != 3 {
		t.Fatalf("commit = %d, want 3 once an entry from term 4 is on a majority", c)
	}
}

// The leader's commit index can be ahead of what this append proves. Entries
// past the end of the append may be leftovers that the leader will replace.
func TestFollowerCommitsOnlyVerifiedEntries(t *testing.T) {
	n := node(1, 3, 2, ents(1, 1, 1, 2, 2))
	n.Step(Message{Type: MsgApp, From: 2, To: 1, Term: 3, Index: 1, LogTerm: 1, Entries: ents(2, 1), Commit: 4})
	if c := n.Status().Commit; c != 2 {
		t.Fatalf("commit = %d, want 2", c)
	}
}

func TestDelayedAppendDoesNotTruncate(t *testing.T) {
	n := node(1, 3, 1, ents(1, 1, 1, 1))
	n.Step(Message{Type: MsgApp, From: 2, To: 1, Term: 1, Index: 0, Entries: ents(1, 1)})
	if l := n.Status().Last; l != 3 {
		t.Fatalf("last = %d: a reordered append dropped acknowledged entries", l)
	}
	n.Step(Message{Type: MsgApp, From: 2, To: 1, Term: 2, Index: 1, LogTerm: 1, Entries: ents(2, 2)})
	if l := n.Status().Last; l != 2 {
		t.Fatalf("last = %d: a conflicting suffix must be dropped", l)
	}
	if rd := flush(n); len(rd.Entries) != 1 || rd.Entries[0].Index != 2 {
		t.Fatalf("must persist the replacement entry, got %+v", rd.Entries)
	}
}

func TestVoteIsPersistedWithItsReply(t *testing.T) {
	n := node(1, 3, 1, nil)
	n.Step(Message{Type: MsgVote, From: 2, To: 1, Term: 2})
	rd := flush(n)
	if rd.HardState == nil || *rd.HardState != (HardState{2, 2}) {
		t.Fatalf("hard state %+v", rd.HardState)
	}
	if find(t, rd.Messages, MsgVoteResp, 2).Reject {
		t.Fatal("vote refused")
	}
	n.Step(Message{Type: MsgVote, From: 3, To: 1, Term: 2, Index: 9, LogTerm: 1})
	if !find(t, flush(n).Messages, MsgVoteResp, 3).Reject {
		t.Fatal("voted twice in one term")
	}
}

// A long divergent suffix must be skipped one term at a time, not one entry
// at a time.
func TestFastBacktracking(t *testing.T) {
	const long = 500
	same := []uint64{1, 1, 1}
	mine, theirs := append([]uint64{}, same...), append([]uint64{}, same...)
	for range long {
		mine, theirs = append(mine, 5), append(theirs, 4)
	}
	l, f := node(1, 3, 5, ents(1, mine...)), node(2, 3, 5, ents(1, theirs...))
	elect(t, l, 3)
	rounds := 0
	for l.progress[2].match != l.log.last() {
		if rounds++; rounds > 6 {
			t.Fatalf("still diverged after %d round trips", rounds)
		}
		for _, m := range flush(l).Messages {
			f.Step(m)
		}
		for _, m := range flush(f).Messages {
			l.Step(m)
		}
	}
}

func TestReadNeedsQuorumAndCurrentTermCommit(t *testing.T) {
	n := node(1, 3, 1, ents(1, 1))
	elect(t, n, 2)
	if err := n.ReadIndex(7); err != nil {
		t.Fatal(err)
	}
	if rd := flush(n); len(rd.Reads) != 0 {
		t.Fatal("read served before anything committed in this term")
	}
	n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 2, Index: 2})
	rd := flush(n)
	if len(rd.Reads) != 0 {
		t.Fatal("read served without confirming leadership")
	}
	hb := find(t, rd.Messages, MsgHeartbeat, 2)
	n.Step(Message{Type: MsgHeartbeatResp, From: 2, To: 1, Term: 2, ReadSeq: hb.ReadSeq - 1})
	if rd := flush(n); len(rd.Reads) != 0 {
		t.Fatal("read served by a heartbeat sent before it")
	}
	n.Step(Message{Type: MsgHeartbeatResp, From: 2, To: 1, Term: 2, ReadSeq: hb.ReadSeq})
	if rd := flush(n); len(rd.Reads) != 1 || rd.Reads[0] != (ReadState{7, 2}) {
		t.Fatalf("reads = %+v", rd.Reads)
	}
}

func TestSingleNodeCommitsOnlyAfterPersisting(t *testing.T) {
	n := node(1, 1, 0, nil)
	n.Campaign()
	rd := n.Ready()
	if len(rd.Committed) != 0 || len(rd.Entries) != 1 {
		t.Fatalf("%+v", rd)
	}
	n.Persisted()
	if rd = flush(n); len(rd.Committed) != 1 {
		t.Fatal("not committed after persisting")
	}
}
