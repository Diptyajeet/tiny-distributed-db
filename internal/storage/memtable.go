package storage

import (
	"bytes"
	"sync/atomic"
)

// Every stored entry has a trailer: sequence number << 8 | kind. Entries sort
// by key, then by descending trailer, so the newest version comes first.
func makeTrailer(seq uint64, kind byte) uint64 { return seq<<8 | uint64(kind) }

const maxTrailer = ^uint64(0)

func compareEntry(ak []byte, at uint64, bk []byte, bt uint64) int {
	if c := bytes.Compare(ak, bk); c != 0 {
		return c
	}
	switch {
	case at > bt:
		return -1
	case at < bt:
		return 1
	}
	return 0
}

const maxHeight = 12

// memtable is a skip list with one writer at a time and lock-free readers.
type memtable struct {
	head   *mnode
	height atomic.Int32
	size   atomic.Int64
	rnd    uint32
	wal    uint64 // number of the WAL that holds this table's data
}

type mnode struct {
	key     []byte
	trailer uint64
	val     []byte
	next    []atomic.Pointer[mnode]
}

func newMemtable(wal uint64) *memtable {
	m := &memtable{head: &mnode{next: make([]atomic.Pointer[mnode], maxHeight)}, rnd: 0x9e3779b9, wal: wal}
	m.height.Store(1)
	return m
}

func (m *memtable) empty() bool { return m.head.next[0].Load() == nil }

func (m *memtable) seek(key []byte, trailer uint64, prev *[maxHeight]*mnode) *mnode {
	x := m.head
	for l := int(m.height.Load()) - 1; ; l-- {
		n := x.next[l].Load()
		for n != nil && compareEntry(n.key, n.trailer, key, trailer) < 0 {
			x, n = n, n.next[l].Load()
		}
		if prev != nil {
			prev[l] = x
		}
		if l == 0 {
			return n
		}
	}
}

func (m *memtable) add(key []byte, trailer uint64, val []byte) {
	var prev [maxHeight]*mnode
	m.seek(key, trailer, &prev)
	h := 1
	for h < maxHeight {
		m.rnd ^= m.rnd << 13
		m.rnd ^= m.rnd >> 17
		m.rnd ^= m.rnd << 5
		if m.rnd&3 != 0 {
			break
		}
		h++
	}
	if cur := int(m.height.Load()); h > cur {
		for l := cur; l < h; l++ {
			prev[l] = m.head
		}
		m.height.Store(int32(h))
	}
	n := &mnode{key: key, trailer: trailer, val: val, next: make([]atomic.Pointer[mnode], h)}
	for l := 0; l < h; l++ {
		n.next[l].Store(prev[l].next[l].Load())
		prev[l].next[l].Store(n)
	}
	m.size.Add(int64(len(key) + len(val) + 64))
}

type memIter struct {
	m *memtable
	n *mnode
}

func (i *memIter) First()                    { i.n = i.m.head.next[0].Load() }
func (i *memIter) SeekGE(k []byte, t uint64) { i.n = i.m.seek(k, t, nil) }
func (i *memIter) Next()                     { i.n = i.n.next[0].Load() }
func (i *memIter) Valid() bool               { return i.n != nil }
func (i *memIter) Entry() ([]byte, uint64)   { return i.n.key, i.n.trailer }
func (i *memIter) Value() []byte             { return i.n.val }
func (i *memIter) Err() error                { return nil }
