package storage

import (
	"bytes"
	"sort"
)

// entryIter walks versioned entries in (key, newest first) order.
type entryIter interface {
	First()
	SeekGE(key []byte, trailer uint64)
	Next()
	Valid() bool
	Entry() (key []byte, trailer uint64)
	Value() []byte
	Err() error
}

// levelIter concatenates the sorted, non-overlapping tables of one level.
type levelIter struct {
	files []*tableMeta
	i     int
	cur   tableIter
}

func (l *levelIter) open(i int) bool {
	l.i = i
	if i >= len(l.files) {
		l.cur = tableIter{t: &table{}, err: l.cur.err}
		return false
	}
	l.cur = tableIter{t: l.files[i].t, err: l.cur.err}
	return true
}

func (l *levelIter) skipEmpty() {
	for !l.cur.Valid() && l.cur.err == nil && l.open(l.i+1) {
		l.cur.First()
	}
}

func (l *levelIter) First() {
	if l.open(0) {
		l.cur.First()
	}
}

func (l *levelIter) SeekGE(k []byte, t uint64) {
	if l.open(sort.Search(len(l.files), func(j int) bool { return bytes.Compare(l.files[j].largest, k) >= 0 })) {
		l.cur.SeekGE(k, t)
		l.skipEmpty()
	}
}

func (l *levelIter) Next()                   { l.cur.Next(); l.skipEmpty() }
func (l *levelIter) Valid() bool             { return l.cur.Valid() }
func (l *levelIter) Entry() ([]byte, uint64) { return l.cur.Entry() }
func (l *levelIter) Value() []byte           { return l.cur.Value() }
func (l *levelIter) Err() error              { return l.cur.err }

// mergeIter merges children. There are few of them, so it scans linearly.
type mergeIter struct {
	kids []entryIter
	min  entryIter
}

func (m *mergeIter) pick() {
	m.min = nil
	var mk []byte
	var mt uint64
	for _, c := range m.kids {
		if !c.Valid() {
			if c.Err() != nil {
				m.min = nil
				return
			}
			continue
		}
		if k, t := c.Entry(); m.min == nil || compareEntry(k, t, mk, mt) < 0 {
			m.min, mk, mt = c, k, t
		}
	}
}

func (m *mergeIter) First() {
	for _, c := range m.kids {
		c.First()
	}
	m.pick()
}

func (m *mergeIter) SeekGE(k []byte, t uint64) {
	for _, c := range m.kids {
		c.SeekGE(k, t)
	}
	m.pick()
}

func (m *mergeIter) Next()                   { m.min.Next(); m.pick() }
func (m *mergeIter) Valid() bool             { return m.min != nil }
func (m *mergeIter) Entry() ([]byte, uint64) { return m.min.Entry() }
func (m *mergeIter) Value() []byte           { return m.min.Value() }
func (m *mergeIter) Err() error {
	for _, c := range m.kids {
		if err := c.Err(); err != nil {
			return err
		}
	}
	return nil
}

// IterOptions bounds an iterator to Lower <= key < Upper. If Prefix is set, the
// caller promises to read only keys whose Options.BloomPrefix equals it, which
// lets the engine skip tables that cannot contain it.
type IterOptions struct {
	Lower, Upper, Prefix []byte
}

// Iter returns live keys in ascending order as of one point in time. Slices it
// returns stay valid and must not be modified. Always call Close.
type Iter struct {
	db    *DB
	v     *version
	m     mergeIter
	seq   uint64
	o     IterOptions
	valid bool
}

func (i *Iter) First() {
	if i.o.Lower != nil {
		i.SeekGE(i.o.Lower)
		return
	}
	i.m.First()
	i.settle(nil)
}

func (i *Iter) SeekGE(key []byte) {
	if bytes.Compare(key, i.o.Lower) < 0 {
		key = i.o.Lower
	}
	i.m.SeekGE(key, makeTrailer(i.seq, 0xff))
	i.settle(nil)
}

func (i *Iter) Next() {
	k, _ := i.m.Entry()
	i.m.Next()
	i.settle(k)
}

// settle advances to the newest visible, undeleted version of a key other
// than skip.
func (i *Iter) settle(skip []byte) {
	i.valid = false
	for i.m.Valid() {
		k, t := i.m.Entry()
		if i.o.Upper != nil && bytes.Compare(k, i.o.Upper) >= 0 {
			return
		}
		if t>>8 <= i.seq && (skip == nil || !bytes.Equal(k, skip)) {
			if byte(t) == kindPut {
				i.valid = true
				return
			}
			skip = k
		}
		i.m.Next()
	}
}

func (i *Iter) Valid() bool   { return i.valid }
func (i *Iter) Key() []byte   { k, _ := i.m.Entry(); return k }
func (i *Iter) Value() []byte { return i.m.Value() }

// Err must be checked once Valid returns false: a read error also ends the scan.
func (i *Iter) Err() error { return i.m.Err() }

func (i *Iter) Close() error {
	if i.v != nil {
		i.db.unref(i.v)
		i.v, i.valid = nil, false
	}
	return i.m.Err()
}
