package raft

import "fmt"

// raftLog holds every entry after the last compaction point in memory.
//
//	base < applied <= commit <= last, and stable <= last
type raftLog struct {
	base, baseTerm uint64 // the entry just before entries[0]
	entries        []Entry
	stable         uint64 // last index known to be on local disk
	commit         uint64
	applied        uint64 // last index handed out for applying
}

func (l *raftLog) last() uint64 { return l.base + uint64(len(l.entries)) }

func (l *raftLog) lastTerm() uint64 { t, _ := l.term(l.last()); return t }

// term reports false for indexes that were compacted or do not exist yet.
func (l *raftLog) term(i uint64) (uint64, bool) {
	switch {
	case i == l.base:
		return l.baseTerm, true
	case i < l.base || i > l.last():
		return 0, false
	}
	return l.entries[i-l.base-1].Term, true
}

func (l *raftLog) matches(i, term uint64) bool {
	t, ok := l.term(i)
	return ok && t == term
}

// slice returns entries in (after, to], which must all be present.
func (l *raftLog) slice(after, to uint64) []Entry {
	return l.entries[after-l.base : to-l.base : to-l.base]
}

func (l *raftLog) upToDate(index, term uint64) bool {
	return term > l.lastTerm() || term == l.lastTerm() && index >= l.last()
}

// appendFrom adds a leader's entries, dropping a conflicting suffix. Entries
// already present are left alone: a delayed append must not truncate the log.
func (l *raftLog) appendFrom(ents []Entry) {
	for i, e := range ents {
		if l.matches(e.Index, e.Term) {
			continue
		}
		if e.Index <= l.commit {
			panic(fmt.Sprintf("raft: entry %d conflicts with a committed entry (commit %d)", e.Index, l.commit))
		}
		// Copy the kept part: slices handed out earlier must not change.
		l.entries = append(l.entries[:e.Index-l.base-1:e.Index-l.base-1], ents[i:]...)
		l.stable = min(l.stable, e.Index-1)
		return
	}
}

// guess finds the last index <= i whose term is <= term. Both sides use it to
// skip a whole conflicting term per round trip.
func (l *raftLog) guess(i, term uint64) (uint64, uint64) {
	for i = min(i, l.last()); i > l.base; i-- {
		if t, _ := l.term(i); t <= term {
			return i, t
		}
	}
	return l.base, l.baseTerm
}

func (l *raftLog) compact(i uint64) {
	if i <= l.base {
		return
	}
	t, ok := l.term(i)
	if !ok || i > l.applied {
		panic(fmt.Sprintf("raft: cannot compact to %d (applied %d)", i, l.applied))
	}
	l.entries = append([]Entry(nil), l.entries[i-l.base:]...)
	l.base, l.baseTerm = i, t
}
