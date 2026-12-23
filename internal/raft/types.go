// Package raft is a pure implementation of the Raft consensus algorithm. It
// performs no I/O, reads no clock and starts no goroutines. The caller feeds in
// ticks, messages, proposals and storage acknowledgements, and carries out the
// work described by Ready.
package raft

import "errors"

// None is the absence of a node. Real node IDs start at 1.
const None uint64 = 0

var (
	ErrNotLeader = errors.New("raft: not the leader")
	ErrTooLarge  = errors.New("raft: proposal too large")
)

// Role is a node's current part in the protocol.
type Role uint8

const (
	Follower Role = iota
	PreCandidate
	Candidate
	Leader
)

func (r Role) String() string {
	return [...]string{"follower", "pre-candidate", "candidate", "leader"}[r]
}

// Entry is one log record. Leaders append an entry with no data when elected.
type Entry struct {
	Term, Index uint64
	Data        []byte
}

// HardState must be durable before any message in the same Ready is sent.
type HardState struct {
	Term, Vote uint64
}

// Snapshot replaces the log up to Index with the state it produced.
type Snapshot struct {
	Index, Term uint64
	Data        []byte
}

type MsgType uint8

const (
	MsgPreVote MsgType = iota
	MsgPreVoteResp
	MsgVote
	MsgVoteResp
	MsgApp
	MsgAppResp
	MsgHeartbeat
	MsgHeartbeatResp
	MsgSnap
)

func (t MsgType) String() string {
	return [...]string{"PreVote", "PreVoteResp", "Vote", "VoteResp", "Append", "AppendResp", "Heartbeat", "HeartbeatResp", "Snapshot"}[t]
}

// Message travels between nodes. Which fields matter depends on Type.
type Message struct {
	Type     MsgType
	From, To uint64
	Term     uint64

	// Append: the entry before Entries. Vote: the candidate's last entry.
	// AppendResp: Index is the last matching index, or the rejected one.
	Index, LogTerm uint64
	Entries        []Entry
	Commit         uint64

	Reject bool
	// On a rejected append, the follower's best guess at where logs diverge.
	HintIndex, HintTerm uint64

	// ReadSeq links heartbeats to the reads waiting on them.
	ReadSeq uint64
	// Snapshot is emitted with no contents: the caller fills it in from its
	// state machine before sending.
	Snapshot *Snapshot
}

// ReadState says that a read with this ID may be served once the state machine
// has applied Index.
type ReadState struct {
	ID, Index uint64
}

// Ready lists the work the caller must do, in this order:
//
//  1. If Snapshot is set, replace the state machine and the whole log with it.
//  2. Write HardState (if set) and Entries, dropping any stored entry at or
//     after Entries[0].Index, and sync.
//  3. Call Node.Persisted.
//  4. Send Messages.
//  5. Apply Committed, then serve Reads whose Index has been applied.
type Ready struct {
	Snapshot  *Snapshot
	HardState *HardState
	Entries   []Entry
	Messages  []Message
	Committed []Entry
	Reads     []ReadState
}

func (r *Ready) Empty() bool {
	return r.Snapshot == nil && r.HardState == nil && len(r.Entries) == 0 &&
		len(r.Messages) == 0 && len(r.Committed) == 0 && len(r.Reads) == 0
}

// Status is a read-only view for metrics and the simulator.
type Status struct {
	ID, Term, Vote, Leader       uint64
	Role                         Role
	First, Last, Commit, Applied uint64
	Match                        map[uint64]uint64 // leader only
}
