package storage

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
)

var (
	ErrNotFound = errors.New("storage: key not found")
	ErrClosed   = errors.New("storage: closed")
)

// Options configures a DB. Zero values select defaults.
type Options struct {
	FS            FS
	MemtableBytes int // flush threshold, default 4 MiB
	TableBytes    int // compaction output size, default 2 MiB
	BaseBytes     int // level 1 size limit, default 10 MiB
	CacheBytes    int // decoded block cache, default 16 MiB
	// Inline runs flushes and compactions inside Write instead of on a
	// background goroutine, which keeps simulations deterministic.
	Inline bool
	// BloomPrefix returns a key prefix to add to bloom filters, or nil. See
	// IterOptions.Prefix.
	BloomPrefix func(key []byte) []byte
}

func (o *Options) defaults() {
	def := func(p *int, v int) {
		if *p == 0 {
			*p = v
		}
	}
	if o.FS == nil {
		o.FS = OS
	}
	def(&o.MemtableBytes, 4<<20)
	def(&o.TableBytes, 2<<20)
	def(&o.BaseBytes, 10<<20)
	def(&o.CacheBytes, 16<<20)
}

// Stats counts background work since Open.
type Stats struct {
	Flushes, Compactions, CompactedBytes uint64
	Tables                               int
	Bytes                                uint64
}

// DB is an ordered key-value store. It is safe for concurrent use, but only one
// DB may use a directory at a time.
type DB struct {
	dir   string
	o     Options
	cache *blockCache

	mu       sync.Mutex
	cond     *sync.Cond // any change to the fields below
	queue    []*writer
	mem, imm *memtable
	wal      File
	cur      *version
	nextFile uint64
	lastSeq  uint64 // newest sequence number visible to readers
	snaps    map[*Snapshot]struct{}
	cursor   [numLevels][]byte // where each level's next compaction starts
	working  bool
	closed   bool
	err      error // sticky: after a failed write nothing can be trusted
	stats    Stats
}

type writer struct {
	b    *Batch
	sync bool
	done bool
	err  error
}

func (db *DB) path(num uint64, ext string) string {
	return filepath.Join(db.dir, fmt.Sprintf("%06d.%s", num, ext))
}

// Open recovers the database in dir, creating it if it does not exist.
func Open(dir string, o Options) (*DB, error) {
	o.defaults()
	db := &DB{dir: dir, o: o, cache: newBlockCache(o.CacheBytes), cur: &version{}, snaps: map[*Snapshot]struct{}{}}
	db.cond = sync.NewCond(&db.mu)
	db.cur.refs.Store(1)
	if err := db.recover(); err != nil {
		db.closeTables()
		return nil, fmt.Errorf("open %s: %w", dir, err)
	}
	return db, nil
}

func (db *DB) recover() error {
	if err := db.o.FS.MkdirAll(db.dir); err != nil {
		return err
	}
	names, err := db.o.FS.List(db.dir)
	if err != nil {
		return err
	}
	m, err := readManifest(db.o.FS, db.dir)
	if err != nil {
		return err
	}
	var logs []uint64
	files := map[string]uint64{}
	for _, n := range names {
		base, ext, _ := strings.Cut(n, ".")
		num, err := strconv.ParseUint(base, 10, 64)
		if err != nil || (ext != "wal" && ext != "sst") {
			continue
		}
		if m == nil {
			// The manifest is always written first, so it has been lost.
			return fmt.Errorf("%w: %s exists but the manifest is missing", ErrCorrupt, n)
		}
		files[n] = num
		db.nextFile = max(db.nextFile, num+1)
		if ext == "wal" && num >= m.logNum {
			logs = append(logs, num) // List sorts; %06d keeps numeric order
		}
	}
	if m == nil {
		m = &manifest{nextFile: 1, logNum: 1}
	}
	db.nextFile = max(db.nextFile, m.nextFile)
	db.lastSeq = m.lastSeq
	db.cur.levels = m.levels
	live := map[uint64]bool{}
	for _, l := range m.levels {
		for _, t := range l {
			if err := db.openMeta(t); err != nil {
				return err
			}
			t.refs.Store(1)
			live[t.num] = true
		}
	}

	mem := newMemtable(0)
	for i, num := range logs {
		f, err := db.o.FS.Open(db.path(num, "wal"))
		if err != nil {
			return err
		}
		torn, err := replayWAL(f, func(p []byte) error {
			seq, b, err := decodeBatch(p)
			if err != nil {
				return err
			}
			for _, op := range b.ops {
				mem.add(op.key, makeTrailer(seq, op.kind), op.val)
				db.lastSeq = max(db.lastSeq, seq)
				seq++
			}
			return nil
		})
		f.Close()
		if err != nil {
			return err
		}
		// A log is synced before its successor is created, so only the last
		// one can legitimately have a torn tail.
		if torn && i != len(logs)-1 {
			return fmt.Errorf("%w: wal %d is damaged but is not the newest", ErrCorrupt, num)
		}
	}
	// Recovered data moves to a table at once, so a torn log is never extended.
	if !mem.empty() {
		t, err := db.writeMemtable(mem, db.allocFile())
		if err != nil {
			return err
		}
		db.cur.levels[0] = append(db.cur.levels[0], t)
		t.refs.Store(1)
		live[t.num] = true
	}
	log := db.allocFile()
	if err := db.saveManifest(db.cur, log); err != nil {
		return err
	}
	if db.wal, err = db.createWAL(log); err != nil {
		return err
	}
	db.mem = newMemtable(log)
	for n, num := range files {
		if strings.HasSuffix(n, ".wal") || !live[num] {
			if err := db.o.FS.Remove(filepath.Join(db.dir, n)); err != nil {
				return err
			}
		}
	}
	return nil
}

func (db *DB) allocFile() uint64 { db.nextFile++; return db.nextFile - 1 }

func (db *DB) createWAL(num uint64) (File, error) {
	f, err := db.o.FS.Create(db.path(num, "wal"))
	if err != nil {
		return nil, err
	}
	return f, db.o.FS.SyncDir(db.dir)
}

func (db *DB) saveManifest(v *version, logNum uint64) error {
	return writeManifest(db.o.FS, db.dir, &manifest{nextFile: db.nextFile, lastSeq: db.lastSeq, logNum: logNum, levels: v.levels})
}

func (db *DB) openMeta(m *tableMeta) error {
	f, err := db.o.FS.Open(db.path(m.num, "sst"))
	if err != nil {
		return err
	}
	if m.t, err = openTable(f, m.num, db.cache); err != nil {
		f.Close()
	}
	return err
}

// Write applies b atomically. With sync it returns only once b is durable;
// without, a crash may lose b and later batches, but never b alone.
func (db *DB) Write(b *Batch, sync bool) error {
	w := &writer{b: b, sync: sync}
	db.mu.Lock()
	defer db.mu.Unlock()
	db.queue = append(db.queue, w)
	for !w.done && db.queue[0] != w {
		db.cond.Wait()
	}
	if w.done {
		return w.err
	}
	// This goroutine leads: it commits its own batch and those queued behind it.
	err := db.makeRoom()
	group := db.queue[:1]
	if err == nil {
		for size := b.size; len(group) < len(db.queue) && size < 1<<20; {
			size += db.queue[len(group)].b.size
			group = db.queue[:len(group)+1]
		}
		group = append([]*writer(nil), group...)
		err = db.commit(group)
	}
	for _, g := range group {
		g.done, g.err = true, err
	}
	db.queue = db.queue[len(group):]
	db.cond.Broadcast()
	return err
}

// commit logs and applies a group. It is called with mu held and releases it
// during I/O; being at the head of the queue is what excludes other writers.
func (db *DB) commit(group []*writer) error {
	seq, mem, wal := db.lastSeq+1, db.mem, db.wal
	db.mu.Unlock()
	var buf []byte
	next, sync := seq, false
	for _, g := range group {
		buf = appendWALRecord(buf, g.b.encode(next))
		next += uint64(len(g.b.ops))
		sync = sync || g.sync
	}
	_, err := wal.Write(buf)
	if err == nil && sync {
		err = wal.Sync()
	}
	if err == nil {
		for _, g := range group {
			for _, op := range g.b.ops {
				mem.add(op.key, makeTrailer(seq, op.kind), op.val)
				seq++
			}
		}
	}
	db.mu.Lock()
	if err != nil {
		db.err = err
		return err
	}
	db.lastSeq = next - 1
	return nil
}

// makeRoom rotates a full memtable, waiting if flushing has fallen behind.
func (db *DB) makeRoom() error {
	for {
		switch {
		case db.err != nil:
			return db.err
		case db.closed:
			return ErrClosed
		case db.mem.size.Load() < int64(db.o.MemtableBytes):
			return nil
		case db.imm != nil || len(db.cur.levels[0]) >= 12:
			db.schedule()
			if db.imm != nil || len(db.cur.levels[0]) >= 12 {
				if db.err == nil {
					db.cond.Wait()
				}
			}
			continue
		}
		if err := db.rotate(); err != nil {
			db.err = err
			return err
		}
		db.schedule()
	}
}

func (db *DB) rotate() error {
	if err := db.wal.Sync(); err != nil {
		return err
	}
	num := db.allocFile()
	f, err := db.createWAL(num)
	if err != nil {
		return err
	}
	db.wal.Close()
	db.wal, db.imm, db.mem = f, db.mem, newMemtable(num)
	return nil
}

// Flush moves the memtable to a table and waits for background work to finish.
func (db *DB) Flush() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	w := &writer{b: &Batch{}}
	db.queue = append(db.queue, w) // exclude writers while rotating
	for db.queue[0] != w {
		db.cond.Wait()
	}
	defer func() { db.queue = db.queue[1:]; w.done = true; db.cond.Broadcast() }()
	for db.imm != nil && db.err == nil {
		db.schedule()
		if db.imm != nil && db.err == nil {
			db.cond.Wait()
		}
	}
	if db.err != nil {
		return db.err
	}
	if db.closed {
		return ErrClosed
	}
	if !db.mem.empty() {
		if err := db.rotate(); err != nil {
			db.err = err
			return err
		}
	}
	db.schedule()
	for db.working {
		db.cond.Wait()
	}
	return db.err
}

// Snapshot pins a point in time for reads.
type Snapshot struct {
	db  *DB
	seq uint64
}

func (db *DB) NewSnapshot() *Snapshot {
	db.mu.Lock()
	defer db.mu.Unlock()
	s := &Snapshot{db, db.lastSeq}
	db.snaps[s] = struct{}{}
	return s
}

func (s *Snapshot) Close() {
	s.db.mu.Lock()
	defer s.db.mu.Unlock()
	delete(s.db.snaps, s)
}

func (s *Snapshot) Get(key []byte) ([]byte, error)       { return s.db.get(key, s) }
func (s *Snapshot) NewIter(o IterOptions) (*Iter, error) { return s.db.newIter(o, s) }
func (db *DB) Get(key []byte) ([]byte, error)            { return db.get(key, nil) }
func (db *DB) NewIter(o IterOptions) (*Iter, error)      { return db.newIter(o, nil) }

// acquire pins the current tables and returns the memtables to read.
func (db *DB) acquire(s *Snapshot) (v *version, mems []*memtable, seq uint64, err error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil, nil, 0, ErrClosed
	}
	if db.err != nil {
		return nil, nil, 0, db.err
	}
	db.cur.refs.Add(1)
	mems = append(mems, db.mem)
	if db.imm != nil {
		mems = append(mems, db.imm)
	}
	seq = db.lastSeq
	if s != nil {
		seq = s.seq
	}
	return db.cur, mems, seq, nil
}

func (db *DB) get(key []byte, s *Snapshot) ([]byte, error) {
	v, mems, seq, err := db.acquire(s)
	if err != nil {
		return nil, err
	}
	defer db.unref(v)
	// Sources are searched newest first, so the first hit wins.
	hit := func(it entryIter) (val []byte, found bool, err error) {
		it.SeekGE(key, makeTrailer(seq, 0xff))
		if !it.Valid() {
			return nil, false, it.Err()
		}
		k, t := it.Entry()
		if !bytes.Equal(k, key) {
			return nil, false, nil
		}
		if byte(t) == kindDelete {
			return nil, true, ErrNotFound
		}
		return it.Value(), true, nil
	}
	for _, m := range mems {
		if val, ok, err := hit(&memIter{m: m}); ok || err != nil {
			return val, err
		}
	}
	for l, files := range v.levels {
		for i := len(files) - 1; i >= 0; i-- {
			f := files[i]
			if bytes.Compare(key, f.smallest) < 0 || bytes.Compare(key, f.largest) > 0 {
				continue
			}
			if bloomMayContain(f.t.bloom, key) {
				if val, ok, err := hit(&tableIter{t: f.t}); ok || err != nil {
					return val, err
				}
			}
			if l > 0 {
				break
			}
		}
	}
	return nil, ErrNotFound
}

func (db *DB) newIter(o IterOptions, s *Snapshot) (*Iter, error) {
	v, mems, seq, err := db.acquire(s)
	if err != nil {
		return nil, err
	}
	it := &Iter{db: db, v: v, seq: seq, o: o}
	for _, m := range mems {
		it.m.kids = append(it.m.kids, &memIter{m: m})
	}
	for l, files := range v.levels {
		var use []*tableMeta
		for _, f := range files {
			if o.Upper != nil && bytes.Compare(f.smallest, o.Upper) >= 0 || bytes.Compare(f.largest, o.Lower) < 0 {
				continue
			}
			if o.Prefix != nil && db.o.BloomPrefix != nil && !bloomMayContain(f.t.bloom, o.Prefix) {
				continue
			}
			use = append(use, f)
		}
		if l > 0 && len(use) > 0 {
			it.m.kids = append(it.m.kids, &levelIter{files: use})
			continue
		}
		for _, f := range use {
			it.m.kids = append(it.m.kids, &tableIter{t: f.t})
		}
	}
	return it, nil
}

// Stats reports counters and the current table set.
func (db *DB) Stats() Stats {
	db.mu.Lock()
	defer db.mu.Unlock()
	s := db.stats
	for _, l := range db.cur.levels {
		for _, t := range l {
			s.Tables++
			s.Bytes += t.size
		}
	}
	return s
}

// Close syncs the log and releases files. All iterators must be closed first.
func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}
	db.closed = true
	for db.working || len(db.queue) > 0 {
		db.cond.Wait()
	}
	err := db.err
	if err == nil {
		err = db.wal.Sync()
	}
	db.wal.Close()
	db.closeTables()
	return err
}

func (db *DB) closeTables() {
	for _, l := range db.cur.levels {
		for _, t := range l {
			if t.t != nil {
				t.t.f.Close()
			}
		}
	}
}
