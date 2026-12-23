package mvcc

import (
	"bytes"
	"encoding/binary"
	"errors"
	"slices"
	"sync/atomic"

	"github.com/Diptyajeet/tiny-distributed-db/internal/storage"
)

// MaxSessions bounds replicated session state. The least recently used session
// is dropped first; its client gets ErrNoSession rather than a double write.
const MaxSessions = 10000

// Store is the versioned key space on top of one node's storage.
type Store struct {
	db *storage.DB
	// newest is the highest version written since startup, or 0 if unknown.
	// It only skips checks whose answer is already certain.
	newest atomic.Uint64
}

func Open(db *storage.DB) (*Store, error) { return &Store{db: db}, nil }

// Restored implements replica.StateMachine.
func (s *Store) Restored() error { s.newest.Store(0); return nil }

type getter interface {
	Get([]byte) ([]byte, error)
	NewIter(storage.IterOptions) (*storage.Iter, error)
}

func getU64(g getter, key []byte) (uint64, error) {
	v, err := g.Get(key)
	if errors.Is(err, storage.ErrNotFound) {
		return 0, nil
	} else if err != nil {
		return 0, err
	}
	if len(v) != 8 {
		return 0, storage.ErrCorrupt
	}
	return binary.BigEndian.Uint64(v), nil
}

func u64(v uint64) []byte { return binary.BigEndian.AppendUint64(nil, v) }

// Watermark is the oldest snapshot that can still be read.
func (s *Store) Watermark() (uint64, error) { return getU64(s.db, keyWatermark) }

// Apply implements replica.StateMachine. Everything it reads comes from
// replicated state, so all nodes compute the same result.
func (s *Store) Apply(index uint64, data []byte, b *storage.Batch) (any, error) {
	if len(data) == 0 {
		return Result{Status: Malformed}, nil
	}
	switch data[0] {
	case cmdTxn:
		t, err := decodeTxn(data[1:])
		if err != nil {
			return Result{Status: Malformed}, nil
		}
		return s.applyTxn(index, t, b)
	case cmdSession:
		return s.applySession(index, b)
	case cmdGC:
		d := decoder{b: data[1:]}
		w, limit := d.uvarint(), d.uvarint()
		if d.bad {
			return Result{Status: Malformed}, nil
		}
		return s.applyGC(w, limit, b)
	case cmdProbe:
		d := decoder{b: data[1:]}
		id, seq := d.uvarint(), d.uvarint()
		if d.bad {
			return Result{Status: Malformed}, nil
		}
		sess, err := s.Session(id)
		switch {
		case err != nil:
			return Result{}, err
		case sess == nil:
			return Result{Status: NoSession}, nil
		case sess.Seq == seq:
			return Result{Version: sess.Version, Reply: string(sess.Reply), Replay: true}, nil
		}
		return Result{Status: NotApplied}, nil
	}
	return Result{Status: Malformed}, nil
}

func (s *Store) applyTxn(index uint64, t *Txn, b *storage.Batch) (Result, error) {
	var lastUse uint64
	if t.Session != 0 {
		sess, err := s.Session(t.Session)
		if err != nil {
			return Result{}, err
		}
		switch {
		case sess == nil:
			return Result{Status: NoSession}, nil
		case t.Seq == sess.Seq:
			return Result{Version: sess.Version, Reply: string(sess.Reply), Replay: true}, nil
		case t.Seq < sess.Seq:
			return Result{Status: StaleRequest}, nil
		}
		lastUse = sess.lastUse
	}
	if w, err := s.Watermark(); err != nil {
		return Result{}, err
	} else if t.Snapshot < w {
		return Result{Status: TooOld}, nil
	}
	if n := s.newest.Load(); n == 0 || n > t.Snapshot {
		for _, w := range t.Writes {
			if hit, err := s.changedSince(Span{Start: w.Key}, t.Snapshot); err != nil {
				return Result{}, err
			} else if hit {
				return Result{Status: Conflict}, nil
			}
		}
		for _, c := range t.Checks {
			if hit, err := s.changedSince(c, t.Snapshot); err != nil {
				return Result{}, err
			} else if hit {
				return Result{Status: Conflict}, nil
			}
		}
	}
	for _, w := range t.Writes {
		if w.Delete {
			b.Put(versionKey(w.Key, index), []byte{0})
		} else {
			b.Put(versionKey(w.Key, index), append([]byte{1}, w.Value...))
		}
	}
	for _, d := range t.Drops {
		if err := s.dropRange(d, index, b); err != nil {
			return Result{}, err
		}
	}
	if len(t.Writes)+len(t.Drops) > 0 {
		s.newest.Store(index)
	}
	if t.Session != 0 {
		b.Delete(ageKey(lastUse, t.Session))
		putSession(b, t.Session, &Session{Seq: t.Seq, Version: index, Reply: t.Reply, lastUse: index})
	}
	return Result{Version: index}, nil
}

// dropRange writes a tombstone for every live key in sp.
func (s *Store) dropRange(sp Span, index uint64, b *storage.Batch) error {
	r := &Reader{s.db.NewSnapshot(), index}
	defer r.Close()
	c := r.cursor(sp.Start, sp.End)
	for c.ok {
		b.Put(versionKey(c.key, index), []byte{0})
		c.next()
	}
	return c.close()
}

// changedSince reports whether any version newer than snapshot exists in sp.
func (s *Store) changedSince(sp Span, snapshot uint64) (bool, error) {
	o := storage.IterOptions{}
	if len(sp.End) == 0 {
		o.Prefix = versionPrefix(sp.Start)
		o.Lower, o.Upper = o.Prefix, versionKey(sp.Start, snapshot)
	} else {
		o.Lower, o.Upper = lowerBound(sp.Start), lowerBound(sp.End)
	}
	it, err := s.db.NewIter(o)
	if err != nil {
		return false, err
	}
	for it.First(); it.Valid(); it.Next() {
		if k := it.Key(); ^binary.BigEndian.Uint64(k[len(k)-8:]) > snapshot {
			return true, it.Close()
		}
	}
	return false, it.Close()
}

// Session is the replicated memory of one client.
type Session struct {
	Seq, Version uint64
	Reply        []byte
	lastUse      uint64
}

func sessionKey(id uint64) []byte  { return append([]byte("ds"), u64(id)...) }
func ageKey(use, id uint64) []byte { return append(append([]byte("da"), u64(use)...), u64(id)...) }

func putSession(b *storage.Batch, id uint64, s *Session) {
	v := slices.Concat(u64(s.Seq), u64(s.Version), u64(s.lastUse), s.Reply)
	b.Put(sessionKey(id), v)
	b.Put(ageKey(s.lastUse, id), nil)
}

// Session returns nil if the session does not exist.
func (s *Store) Session(id uint64) (*Session, error) {
	v, err := s.db.Get(sessionKey(id))
	if errors.Is(err, storage.ErrNotFound) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	if len(v) < 24 {
		return nil, storage.ErrCorrupt
	}
	return &Session{binary.BigEndian.Uint64(v), binary.BigEndian.Uint64(v[8:]), v[24:], binary.BigEndian.Uint64(v[16:])}, nil
}

func (s *Store) applySession(index uint64, b *storage.Batch) (Result, error) {
	n, err := getU64(s.db, keySessions)
	if err != nil {
		return Result{}, err
	}
	if n >= MaxSessions {
		it, err := s.db.NewIter(storage.IterOptions{Lower: []byte("da"), Upper: []byte("db")})
		if err != nil {
			return Result{}, err
		}
		if it.First(); it.Valid() {
			b.Delete(it.Key())
			b.Delete(append([]byte("ds"), it.Key()[10:]...))
			n--
		}
		if err := it.Close(); err != nil {
			return Result{}, err
		}
	}
	b.Put(keySessions, u64(n+1))
	putSession(b, index, &Session{lastUse: index})
	return Result{Version: index}, nil
}

// applyGC removes versions no permitted snapshot can see. For each key that is
// everything older than the newest version at or below the watermark, and that
// version too if it is a tombstone. Work is bounded per command: the position
// reached is itself replicated.
func (s *Store) applyGC(watermark, limit uint64, b *storage.Batch) (Result, error) {
	cur, err := s.Watermark()
	if err != nil {
		return Result{}, err
	}
	cursor, err := s.db.Get(keyCursor)
	if errors.Is(err, storage.ErrNotFound) {
		cursor, err = []byte("dv"), nil
	}
	if err != nil {
		return Result{}, err
	}
	if watermark > cur {
		b.Put(keyWatermark, u64(watermark))
	} else {
		watermark = cur
	}
	it, err := s.db.NewIter(storage.IterOptions{Lower: cursor, Upper: []byte("dw")})
	if err != nil {
		return Result{}, err
	}
	res := Result{GC: true}
	var prefix []byte
	covered := false // a version at or below the watermark was already seen
	seen := uint64(0)
	next := []byte("dv")
	for it.First(); it.Valid(); it.Next() {
		k := it.Key()
		p := k[:len(k)-8]
		if !bytes.Equal(p, prefix) {
			if seen >= limit { // stop only between keys
				next, res.More = p, true
				break
			}
			prefix, covered = p, false
		}
		seen++
		if ^binary.BigEndian.Uint64(k[len(k)-8:]) > watermark {
			continue
		}
		if covered || it.Value()[0] == 0 {
			b.Delete(k)
			res.Removed++
		}
		covered = true
	}
	b.Put(keyCursor, next)
	return res, it.Close()
}

// Reader reads the state as of one version. It pins a storage snapshot, so
// garbage collection cannot remove data while it is open.
type Reader struct {
	snap    *storage.Snapshot
	version uint64
}

// Reader fails with ErrTooOld if version is below the watermark.
func (s *Store) Reader(version uint64) (*Reader, error) {
	snap := s.db.NewSnapshot()
	w, err := getU64(snap, keyWatermark)
	if err == nil && version < w {
		err = ErrTooOld
	}
	if err != nil {
		snap.Close()
		return nil, err
	}
	return &Reader{snap, version}, nil
}

func (r *Reader) Close() { r.snap.Close() }

// Get reports false if the key does not exist at this version.
func (r *Reader) Get(key []byte) (val []byte, ok bool, err error) {
	p := versionPrefix(key)
	it, err := r.snap.NewIter(storage.IterOptions{Lower: versionKey(key, r.version), Upper: versionKey(key, 0)[:len(p)+8], Prefix: p})
	if err != nil {
		return nil, false, err
	}
	if it.First(); it.Valid() && it.Value()[0] == 1 {
		val, ok = it.Value()[1:], true
	}
	return val, ok, it.Close()
}

// cursor walks live keys in [lo, hi) as of the reader's version.
type cursor struct {
	it       *storage.Iter
	version  uint64
	key, val []byte
	ok       bool
	err      error
}

func (r *Reader) cursor(lo, hi []byte) *cursor {
	o := storage.IterOptions{Lower: lowerBound(lo), Upper: []byte("dw")}
	if len(hi) > 0 {
		o.Upper = lowerBound(hi)
	}
	c := &cursor{version: r.version}
	if c.it, c.err = r.snap.NewIter(o); c.err == nil {
		c.it.First()
		c.settle(nil)
	}
	return c
}

func (c *cursor) next() {
	k := c.it.Key()
	c.it.Next()
	c.settle(k[:len(k)-8])
}

func (c *cursor) settle(done []byte) {
	c.ok = false
	for ; c.it.Valid(); c.it.Next() {
		k := c.it.Key()
		p := k[:len(k)-8]
		if done != nil && bytes.Equal(p, done) || ^binary.BigEndian.Uint64(k[len(k)-8:]) > c.version {
			continue
		}
		if c.it.Value()[0] == 0 {
			done = p
			continue
		}
		c.key, _, c.err = splitVersionKey(k)
		c.val, c.ok = c.it.Value()[1:], c.err == nil
		return
	}
}

func (c *cursor) close() error {
	if c.it == nil {
		return c.err
	}
	if err := c.it.Close(); c.err == nil {
		c.err = err
	}
	return c.err
}
