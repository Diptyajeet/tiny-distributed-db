package raft

import (
	"fmt"
	"slices"
)

const (
	maxBatchBytes   = 1 << 20 // entry bytes per append message
	maxInflight     = 4096    // unacknowledged entries per follower
	MaxProposalSize = 32 << 20
)

// Config describes a node at startup. The log fields come from local storage.
type Config struct {
	ID    uint64
	Peers []uint64 // every voter, including ID

	ElectionTicks  int // default 10; the actual timeout is 1-2x this
	HeartbeatTicks int // default 2
	Rand           func(n int) int

	HardState           HardState
	BaseIndex, BaseTerm uint64  // last compacted entry
	Entries             []Entry // everything after BaseIndex
	Applied             uint64  // what the state machine already reflects
}

// Node is the consensus state of one server. It is not safe for concurrent use.
type Node struct {
	id     uint64
	peers  []uint64
	cfg    Config
	log    raftLog
	term   uint64
	vote   uint64
	saved  HardState // last value returned in Ready
	role   Role
	leader uint64

	elapsed   int // ticks since hearing from a leader, or since campaigning
	timeout   int
	heartbeat int // leader: ticks since the last heartbeat
	votes     map[uint64]bool
	progress  map[uint64]*progress

	readSeq  uint64
	reads    []pendingRead
	early    []uint64 // reads that arrived before this term's first commit
	outReads []ReadState

	msgs     []Message
	snapshot *Snapshot
	inReady  bool
	ackIndex uint64 // last entry of the outstanding Ready
	ackTerm  uint64
}

type pendingRead struct {
	id, index, seq uint64
}

// progress is the leader's view of one follower.
type progress struct {
	match, next uint64
	// While probing, one append is outstanding at a time. Once a match is
	// found the leader streams entries without waiting.
	probing bool
	paused  bool
	snapAge int  // ticks since a snapshot was sent; 0 when none is pending
	active  bool // heard from since the last quorum check
	readSeq uint64
}

func New(c Config) *Node {
	if c.ElectionTicks == 0 {
		c.ElectionTicks = 10
	}
	if c.HeartbeatTicks == 0 {
		c.HeartbeatTicks = 2
	}
	if !slices.Contains(c.Peers, c.ID) || c.ID == None {
		panic("raft: peers must include this node")
	}
	for i, e := range c.Entries {
		if e.Index != c.BaseIndex+uint64(i)+1 {
			panic("raft: stored log has a gap")
		}
	}
	n := &Node{id: c.ID, peers: slices.Clone(c.Peers), cfg: c, term: c.HardState.Term, vote: c.HardState.Vote, saved: c.HardState}
	slices.Sort(n.peers)
	n.log = raftLog{base: c.BaseIndex, baseTerm: c.BaseTerm, entries: c.Entries, commit: c.Applied, applied: c.Applied}
	n.log.stable = n.log.last()
	if c.Applied < c.BaseIndex || c.Applied > n.log.last() {
		panic(fmt.Sprintf("raft: applied index %d is outside the log (%d, %d]", c.Applied, c.BaseIndex, n.log.last()))
	}
	n.cfg.Entries = nil
	n.become(Follower, n.term, None)
	return n
}

func (n *Node) quorum() int { return len(n.peers)/2 + 1 }

func (n *Node) become(r Role, term, leader uint64) {
	if term != n.term {
		n.term, n.vote = term, None
	}
	n.role, n.leader = r, leader
	n.elapsed = 0
	n.timeout = n.cfg.ElectionTicks + n.cfg.Rand(n.cfg.ElectionTicks)
	n.votes, n.progress = nil, nil
	n.reads, n.early = nil, nil
}

func (n *Node) send(m Message) {
	m.From = n.id
	if m.Term == 0 {
		m.Term = n.term
	}
	n.msgs = append(n.msgs, m)
}

// Tick advances logical time by one unit.
func (n *Node) Tick() {
	n.elapsed++
	if n.role != Leader {
		if n.elapsed >= n.timeout {
			n.campaign(PreCandidate)
		}
		return
	}
	if n.elapsed >= n.cfg.ElectionTicks {
		// A leader cut off from the majority steps down, so clients stop
		// waiting on it.
		n.elapsed = 0
		active := 1
		for _, id := range n.peers {
			if p := n.progress[id]; id != n.id && p.active {
				active++
				p.active = false
			}
		}
		if active < n.quorum() {
			n.become(Follower, n.term, None)
			return
		}
	}
	for _, p := range n.progress {
		if p.snapAge > 0 {
			if p.snapAge++; p.snapAge > 4*n.cfg.ElectionTicks {
				p.snapAge, p.paused = 0, false // assume it was lost
			}
		}
	}
	if n.heartbeat++; n.heartbeat >= n.cfg.HeartbeatTicks {
		n.broadcastHeartbeat()
	}
}

// Campaign starts an election at once instead of waiting for the timeout.
func (n *Node) Campaign() {
	if n.role != Leader {
		n.campaign(PreCandidate)
	}
}

// campaign asks for votes. The pre-vote round does not change the term, so a
// node that cannot win never disturbs a working leader.
func (n *Node) campaign(r Role) {
	term, typ := n.term+1, MsgPreVote
	if r == Candidate {
		n.become(Candidate, term, None)
		n.vote, typ = n.id, MsgVote
	} else {
		n.become(PreCandidate, n.term, None)
	}
	n.votes = map[uint64]bool{}
	for _, id := range n.peers {
		if id != n.id {
			n.send(Message{Type: typ, To: id, Term: term, Index: n.log.last(), LogTerm: n.log.lastTerm()})
		}
	}
	n.recordVote(n.id, true)
}

func (n *Node) recordVote(from uint64, granted bool) {
	if _, dup := n.votes[from]; !dup {
		n.votes[from] = granted
	}
	yes := 0
	for _, v := range n.votes {
		if v {
			yes++
		}
	}
	switch {
	case yes >= n.quorum() && n.role == PreCandidate:
		n.campaign(Candidate)
	case yes >= n.quorum():
		n.becomeLeader()
	case len(n.votes)-yes >= n.quorum():
		n.become(Follower, n.term, None)
	}
}

func (n *Node) becomeLeader() {
	n.become(Leader, n.term, n.id)
	n.heartbeat, n.readSeq = 0, 0
	n.progress = map[uint64]*progress{}
	for _, id := range n.peers {
		n.progress[id] = &progress{next: n.log.last() + 1, probing: true, active: true}
	}
	// Entries from earlier terms cannot be committed by counting replicas.
	// Committing this empty entry commits them all.
	n.appendLocal(nil)
}

func (n *Node) appendLocal(data []byte) uint64 {
	i := n.log.last() + 1
	n.log.entries = append(n.log.entries, Entry{Term: n.term, Index: i, Data: data})
	return i // Ready sends it, batched with its neighbours
}

// Propose appends data to the leader's log and returns its position. The
// command is committed only if the entry later applied there has this term.
func (n *Node) Propose(data []byte) (index, term uint64, err error) {
	if n.role != Leader {
		return 0, 0, ErrNotLeader
	}
	if len(data) > MaxProposalSize {
		return 0, 0, ErrTooLarge
	}
	return n.appendLocal(data), n.term, nil
}

// ReadIndex asks for a point at which a linearizable read may be served. If
// leadership is lost first, no ReadState is ever produced for id.
func (n *Node) ReadIndex(id uint64) error {
	if n.role != Leader {
		return ErrNotLeader
	}
	// Until an entry of this term commits, the leader may not know the true
	// commit index.
	if t, _ := n.log.term(n.log.commit); t != n.term {
		n.early = append(n.early, id)
		return nil
	}
	n.readSeq++
	n.reads = append(n.reads, pendingRead{id, n.log.commit, n.readSeq})
	n.broadcastHeartbeat()
	n.releaseReads()
	return nil
}

func (n *Node) releaseReads() {
	n.progress[n.id].readSeq = n.readSeq
	seq := n.quorumOf(func(p *progress) uint64 { return p.readSeq })
	for len(n.reads) > 0 && n.reads[0].seq <= seq {
		n.outReads = append(n.outReads, ReadState{n.reads[0].id, n.reads[0].index})
		n.reads = n.reads[1:]
	}
}

// quorumOf returns the largest value that a majority of nodes have reached.
func (n *Node) quorumOf(f func(*progress) uint64) uint64 {
	vals := make([]uint64, 0, len(n.peers))
	for _, p := range n.progress {
		vals = append(vals, f(p))
	}
	slices.Sort(vals)
	return vals[len(vals)-n.quorum()]
}

func (n *Node) broadcastHeartbeat() {
	n.heartbeat = 0
	for _, id := range n.peers {
		if id != n.id {
			// Never tell a follower about a commit it may not hold.
			n.send(Message{Type: MsgHeartbeat, To: id, Commit: min(n.log.commit, n.progress[id].match), ReadSeq: n.readSeq})
		}
	}
}

// sendAppend sends what the follower lacks. With force it sends an empty
// append when there is nothing new, which reveals earlier losses.
func (n *Node) sendAppend(to uint64, force bool) {
	p := n.progress[to]
	if p.paused || p.snapAge > 0 {
		return
	}
	prev := p.next - 1
	prevTerm, ok := n.log.term(prev)
	if !ok {
		p.snapAge = 1
		n.send(Message{Type: MsgSnap, To: to, Snapshot: &Snapshot{}})
		return
	}
	end, bytes := prev, 0
	if p.probing || prev-min(prev, p.match) < maxInflight {
		for end < n.log.last() && bytes < maxBatchBytes {
			end++
			bytes += len(n.log.entries[end-n.log.base-1].Data) + 16
		}
	}
	if end == prev && !force {
		return
	}
	n.send(Message{Type: MsgApp, To: to, Index: prev, LogTerm: prevTerm, Entries: n.log.slice(prev, end), Commit: n.log.commit})
	if p.probing {
		p.paused = true
	} else {
		p.next = end + 1
	}
}

// Step handles a message from another node.
func (n *Node) Step(m Message) {
	if m.To != n.id || !slices.Contains(n.peers, m.From) {
		return
	}
	fromLeader := m.Type == MsgApp || m.Type == MsgHeartbeat || m.Type == MsgSnap
	isVote := m.Type == MsgVote || m.Type == MsgPreVote
	if isVote && m.Term > n.term && n.leader != None && n.elapsed < n.cfg.ElectionTicks {
		return // a live leader exists: ignore attempts to replace it
	}
	switch {
	case m.Term > n.term:
		if m.Type == MsgPreVote || m.Type == MsgPreVoteResp && !m.Reject {
			break // these carry a future term that nobody has entered yet
		}
		leader := None
		if fromLeader {
			leader = m.From
		}
		n.become(Follower, m.Term, leader)
	case m.Term < n.term:
		// Answer with the newer term so a stale sender catches up. Without
		// this, a node ahead in term could never rejoin under pre-vote.
		if fromLeader {
			n.send(Message{Type: MsgAppResp, To: m.From, Reject: true})
		} else if m.Type == MsgPreVote {
			n.send(Message{Type: MsgPreVoteResp, To: m.From, Reject: true})
		}
		return
	}
	if fromLeader {
		if n.role == Leader {
			panic(fmt.Sprintf("raft: two leaders in term %d: %d and %d", n.term, n.id, m.From))
		}
		if n.role != Follower || n.leader != m.From {
			n.become(Follower, n.term, m.From)
		}
		n.elapsed = 0
	}
	switch m.Type {
	case MsgPreVote:
		ok := m.Term > n.term && n.log.upToDate(m.Index, m.LogTerm)
		r := Message{Type: MsgPreVoteResp, To: m.From, Reject: !ok}
		if ok {
			r.Term = m.Term
		}
		n.send(r)
	case MsgVote:
		ok := (n.vote == None && n.leader == None || n.vote == m.From) && n.log.upToDate(m.Index, m.LogTerm)
		if ok {
			n.vote, n.elapsed = m.From, 0
		}
		n.send(Message{Type: MsgVoteResp, To: m.From, Reject: !ok})
	case MsgPreVoteResp:
		if n.role == PreCandidate && (m.Reject || m.Term == n.term+1) {
			n.recordVote(m.From, !m.Reject)
		}
	case MsgVoteResp:
		if n.role == Candidate {
			n.recordVote(m.From, !m.Reject)
		}
	case MsgApp:
		n.handleAppend(m)
	case MsgHeartbeat:
		n.commitTo(m.Commit)
		n.send(Message{Type: MsgHeartbeatResp, To: m.From, ReadSeq: m.ReadSeq})
	case MsgSnap:
		n.handleSnapshot(m)
	case MsgAppResp, MsgHeartbeatResp:
		if n.role == Leader {
			n.handleResponse(m)
		}
	}
}

func (n *Node) commitTo(i uint64) { n.log.commit = max(n.log.commit, min(i, n.log.last())) }

func (n *Node) handleAppend(m Message) {
	r := Message{Type: MsgAppResp, To: m.From, Index: m.Index}
	switch {
	case m.Index < n.log.commit:
		// Old news. Everything up to commit is known to match.
		r.Index = n.log.commit
	case n.log.matches(m.Index, m.LogTerm):
		n.log.appendFrom(m.Entries)
		r.Index = m.Index + uint64(len(m.Entries))
		// Entries past r.Index might not match the leader, so stop there.
		n.commitTo(min(m.Commit, r.Index))
	default:
		r.Reject = true
		r.HintIndex, r.HintTerm = n.log.guess(m.Index, m.LogTerm)
	}
	n.send(r)
}

func (n *Node) handleSnapshot(m Message) {
	s := m.Snapshot
	switch {
	case s == nil:
		return
	case s.Index <= n.log.commit:
	case n.log.matches(s.Index, s.Term):
		n.log.commit = s.Index // the log already has it all
	default:
		n.log = raftLog{base: s.Index, baseTerm: s.Term, stable: s.Index, commit: s.Index, applied: s.Index}
		n.snapshot = s
	}
	n.send(Message{Type: MsgAppResp, To: m.From, Index: n.log.commit})
}

func (n *Node) handleResponse(m Message) {
	p := n.progress[m.From]
	p.active = true
	if m.Type == MsgHeartbeatResp {
		p.readSeq = max(p.readSeq, m.ReadSeq)
		n.releaseReads()
		p.paused = false
		if p.match < n.log.last() {
			n.sendAppend(m.From, true)
		}
		return
	}
	if m.Reject {
		if m.Index <= p.match || p.probing && m.Index != p.next-1 {
			return // stale
		}
		hint, _ := n.log.guess(m.HintIndex, m.HintTerm)
		if m.HintIndex < n.log.base {
			hint = m.HintIndex // too far behind: a snapshot is needed
		}
		p.next = max(p.match+1, min(m.Index, hint+1))
		p.probing, p.paused = true, false
		n.sendAppend(m.From, true)
		return
	}
	if m.Index > n.log.last() {
		return
	}
	if m.Index > p.match || p.probing {
		p.match = max(p.match, m.Index)
		p.next = max(p.next, p.match+1)
		if p.probing {
			p.next = p.match + 1
		}
		p.probing, p.paused, p.snapAge = false, false, 0
		n.maybeCommit()
	}
	n.sendAppend(m.From, false)
}

func (n *Node) maybeCommit() {
	n.progress[n.id].match = n.log.stable // the leader's own vote also needs disk
	i := n.quorumOf(func(p *progress) uint64 { return p.match })
	if t, _ := n.log.term(i); i <= n.log.commit || t != n.term {
		return
	}
	n.log.commit = i
	for _, id := range n.early {
		n.readSeq++
		n.reads = append(n.reads, pendingRead{id, i, n.readSeq})
	}
	// Followers learn the new commit index now rather than at the next append.
	n.early = nil
	n.broadcastHeartbeat()
	n.releaseReads()
}

// Ready returns outstanding work. Persisted must be called before the next one.
func (n *Node) Ready() Ready {
	if n.inReady {
		panic("raft: Ready called before Persisted")
	}
	n.inReady = true
	if n.role == Leader {
		for _, id := range n.peers {
			if id != n.id {
				n.sendAppend(id, false)
			}
		}
	}
	rd := Ready{Snapshot: n.snapshot, Messages: n.msgs, Reads: n.outReads}
	n.snapshot, n.msgs, n.outReads = nil, nil, nil
	if hs := (HardState{n.term, n.vote}); hs != n.saved {
		n.saved = hs
		rd.HardState = &hs
	}
	if last := n.log.last(); last > n.log.stable {
		rd.Entries = n.log.slice(n.log.stable, last)
	}
	n.ackIndex, n.ackTerm = n.log.last(), n.log.lastTerm()
	if n.log.commit > n.log.applied {
		rd.Committed = n.log.slice(n.log.applied, n.log.commit)
		n.log.applied = n.log.commit
	}
	return rd
}

// Persisted acknowledges that steps 1 and 2 of the last Ready are durable.
func (n *Node) Persisted() {
	if !n.inReady {
		panic("raft: Persisted without Ready")
	}
	n.inReady = false
	// The log may have been truncated since; only trust what still matches.
	if n.log.matches(n.ackIndex, n.ackTerm) {
		n.log.stable = max(n.log.stable, n.ackIndex)
	}
	if n.role == Leader {
		n.maybeCommit()
	}
}

// Compact forgets entries up to index, which must already be applied.
func (n *Node) Compact(index uint64) { n.log.compact(index) }

// Term returns the term of the entry at index, if it is still in the log.
func (n *Node) Term(index uint64) (uint64, bool) { return n.log.term(index) }

func (n *Node) Leader() (id uint64, isLeader bool) { return n.leader, n.role == Leader }

// Entries returns the uncompacted log. The caller must not modify it.
func (n *Node) Entries() []Entry { return n.log.slice(n.log.base, n.log.last()) }

func (n *Node) Status() Status {
	s := Status{ID: n.id, Term: n.term, Vote: n.vote, Leader: n.leader, Role: n.role,
		First: n.log.base + 1, Last: n.log.last(), Commit: n.log.commit, Applied: n.log.applied}
	if n.role == Leader {
		s.Match = map[uint64]uint64{}
		for id, p := range n.progress {
			s.Match[id] = p.match
		}
	}
	return s
}
