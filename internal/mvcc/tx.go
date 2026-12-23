package mvcc

import (
	"bytes"
	"slices"
)

// Tx is an open transaction. It reads from a fixed snapshot plus its own
// buffered writes, which stay in memory until commit. Not safe for concurrent
// use.
type Tx struct {
	store    *Store
	Snapshot uint64
	reader   *Reader
	writes   map[string]Write
	order    []string // sorted keys of writes
	undo     []undo
	checks   []Span
	drops    []Span
	size     int
	// TrackReads records every key and range read, so that commit fails if any
	// of them changed. Single-statement writes use it: the statement then acts
	// as if it ran entirely at its commit point.
	TrackReads bool
}

type undo struct {
	key  string
	old  Write
	had  bool
	drop bool // undoes DropRange instead of a write
	size int
}

func (s *Store) Begin(snapshot uint64) *Tx {
	return &Tx{store: s, Snapshot: snapshot, writes: map[string]Write{}}
}

func (t *Tx) read() (*Reader, error) {
	if t.reader == nil {
		r, err := t.store.Reader(t.Snapshot)
		if err != nil {
			return nil, err
		}
		t.reader = r
	}
	return t.reader, nil
}

// Release lets go of storage between statements. Reads may continue after it.
func (t *Tx) Release() {
	if t.reader != nil {
		t.reader.Close()
		t.reader = nil
	}
}

// Check makes commit fail if sp changes after the snapshot.
func (t *Tx) Check(sp Span) {
	if n := len(t.checks); n > 0 && bytes.Equal(t.checks[n-1].Start, sp.Start) && bytes.Equal(t.checks[n-1].End, sp.End) {
		return
	}
	t.checks = append(t.checks, sp)
}

func (t *Tx) Get(key []byte) ([]byte, bool, error) {
	if t.TrackReads {
		t.Check(Span{Start: key})
	}
	if w, ok := t.writes[string(key)]; ok {
		return w.Value, !w.Delete, nil
	}
	r, err := t.read()
	if err != nil {
		return nil, false, err
	}
	return r.Get(key)
}

func (t *Tx) set(w Write) {
	k := string(w.Key)
	old, had := t.writes[k]
	t.undo = append(t.undo, undo{key: k, old: old, had: had, size: t.size})
	if !had {
		i, _ := slices.BinarySearch(t.order, k)
		t.order = slices.Insert(t.order, i, k)
	}
	t.writes[k] = w
	t.size += len(w.Key) + len(w.Value) + 16
}

func (t *Tx) Put(key, val []byte) { t.set(Write{Key: key, Value: val}) }
func (t *Tx) Delete(key []byte)   { t.set(Write{Key: key, Delete: true}) }

// Size approximates the bytes written so far, including overwritten values.
func (t *Tx) Size() int      { return t.size }
func (t *Tx) ReadOnly() bool { return len(t.writes) == 0 && len(t.drops) == 0 }

// DropRange deletes everything in sp at commit. This transaction itself keeps
// seeing the range, so the caller must stop using it.
func (t *Tx) DropRange(sp Span) {
	from, _ := slices.BinarySearch(t.order, string(sp.Start))
	to, _ := slices.BinarySearch(t.order, string(sp.End))
	for _, k := range t.order[from:to] { // nothing written here may outlive the drop
		t.Delete([]byte(k))
	}
	t.undo = append(t.undo, undo{drop: true, size: t.size})
	t.drops = append(t.drops, sp)
}

// Mark returns a position for Undo, which is how a failed statement leaves
// the rest of its transaction intact.
func (t *Tx) Mark() int { return len(t.undo) }

func (t *Tx) Undo(mark int) {
	for len(t.undo) > mark {
		u := t.undo[len(t.undo)-1]
		t.undo = t.undo[:len(t.undo)-1]
		t.size = u.size
		if u.drop {
			t.drops = t.drops[:len(t.drops)-1]
			continue
		}
		if u.had {
			t.writes[u.key] = u.old
			continue
		}
		delete(t.writes, u.key)
		i, _ := slices.BinarySearch(t.order, u.key)
		t.order = slices.Delete(t.order, i, i+1)
	}
}

// Scan calls fn for each live key in [lo, hi) in order until it returns false.
// An empty hi means no upper bound. fn may write to the transaction, but the
// scan sees only the writes that existed when it started.
func (t *Tx) Scan(lo, hi []byte, fn func(key, val []byte) (bool, error)) error {
	if t.TrackReads {
		end := hi
		if len(end) == 0 {
			end = bytes.Repeat([]byte{0xff}, 16)
		}
		t.Check(Span{lo, end})
	}
	r, err := t.read()
	if err != nil {
		return err
	}
	from, _ := slices.BinarySearch(t.order, string(lo))
	to := len(t.order)
	if len(hi) > 0 {
		to, _ = slices.BinarySearch(t.order, string(hi))
	}
	mine := make([]Write, 0, max(0, to-from))
	for i := from; i < to; i++ {
		mine = append(mine, t.writes[t.order[i]])
	}
	c := r.cursor(lo, hi)
	for c.err == nil && (c.ok || len(mine) > 0) {
		cmp := 1
		if c.ok && len(mine) > 0 {
			cmp = bytes.Compare(mine[0].Key, c.key)
		} else if len(mine) > 0 {
			cmp = -1
		}
		var k, v []byte
		skip := false
		if cmp <= 0 {
			k, v, skip = mine[0].Key, mine[0].Value, mine[0].Delete
			mine = mine[1:]
		} else {
			k, v = c.key, c.val
		}
		if cmp >= 0 {
			c.next()
		}
		if skip {
			continue
		}
		if more, err := fn(k, v); err != nil || !more {
			c.close()
			return err
		}
	}
	return c.close()
}

// Txn builds the commit request.
func (t *Tx) Txn(session, seq uint64, reply []byte) *Txn {
	c := &Txn{Snapshot: t.Snapshot, Session: session, Seq: seq, Reply: reply, Checks: t.checks, Drops: t.drops}
	for _, k := range t.order {
		c.Writes = append(c.Writes, t.writes[k])
	}
	return c
}
