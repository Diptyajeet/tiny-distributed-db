package storage

import (
	"bytes"
	"slices"
)

// unref drops a reader's hold on v, deleting tables nothing uses any more.
func (db *DB) unref(v *version) {
	if v.refs.Add(-1) != 0 {
		return
	}
	for _, l := range v.levels {
		for _, t := range l {
			if t.refs.Add(-1) == 0 {
				t.t.f.Close()
				// Best effort: Open removes any table the manifest omits.
				_ = db.o.FS.Remove(db.path(t.num, "sst"))
			}
		}
	}
}

// schedule starts background work if there is any. mu is held.
func (db *DB) schedule() {
	if db.working || db.err != nil || (db.imm == nil && db.pick() == nil) {
		return
	}
	db.working = true
	if db.o.Inline {
		db.work()
		return
	}
	go func() {
		db.mu.Lock()
		defer db.mu.Unlock()
		db.work()
	}()
}

// work flushes and compacts until nothing is left. mu is held on entry and
// exit, and released during I/O. Only one work call runs at a time, so it is
// the only code that replaces db.cur.
func (db *DB) work() {
	for db.err == nil && !db.closed {
		var err error
		if db.imm != nil {
			err = db.flushImm()
		} else if c := db.pick(); c != nil {
			err = db.compact(c)
		} else {
			break
		}
		if err != nil {
			db.err = err
		}
		db.cond.Broadcast()
	}
	db.working = false
	db.cond.Broadcast()
}

func (db *DB) newTable(num uint64) (*tableWriter, error) {
	f, err := db.o.FS.Create(db.path(num, "sst"))
	return &tableWriter{f: f, prefix: db.o.BloomPrefix}, err
}

func (db *DB) finishTable(w *tableWriter, num uint64) (*tableMeta, error) {
	size, err := w.finish()
	if cerr := w.f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return nil, err
	}
	m := &tableMeta{num: num, size: size, smallest: w.first, largest: slices.Clone(w.lastKey)}
	return m, db.openMeta(m)
}

func (db *DB) writeMemtable(m *memtable, num uint64) (*tableMeta, error) {
	w, err := db.newTable(num)
	if err != nil {
		return nil, err
	}
	it := &memIter{m: m}
	for it.First(); it.Valid(); it.Next() {
		w.add(it.n.key, it.n.trailer, it.n.val)
	}
	return db.finishTable(w, num)
}

func (db *DB) flushImm() error {
	imm, num := db.imm, db.allocFile()
	db.mu.Unlock()
	t, err := db.writeMemtable(imm, num)
	db.mu.Lock()
	if err != nil {
		return err
	}
	if err := db.install(nil, 0, []*tableMeta{t}); err != nil {
		return err
	}
	db.imm = nil
	db.stats.Flushes++
	return db.o.FS.Remove(db.path(imm.wal, "wal"))
}

// install publishes a version with gone removed and add placed in level.
// Table contents and the manifest are durable before readers see it.
func (db *DB) install(gone []*tableMeta, level int, add []*tableMeta) error {
	v := &version{}
	for l, files := range db.cur.levels {
		for _, f := range files {
			if !slices.Contains(gone, f) {
				v.levels[l] = append(v.levels[l], f)
			}
		}
	}
	v.levels[level] = append(v.levels[level], add...)
	if level > 0 {
		slices.SortFunc(v.levels[level], func(a, b *tableMeta) int { return bytes.Compare(a.smallest, b.smallest) })
	}
	// Until the old memtable is flushed its log must survive.
	log := db.mem.wal
	if db.imm != nil && level > 0 {
		log = db.imm.wal
	}
	if err := db.saveManifest(v, log); err != nil {
		return err
	}
	v.refs.Store(1)
	for _, l := range v.levels {
		for _, f := range l {
			f.refs.Add(1)
		}
	}
	old := db.cur
	db.cur = v
	db.unref(old)
	return nil
}

type compaction struct {
	level  int // inputs come from level and level+1; output goes to level+1
	inputs [2][]*tableMeta
}

const l0Trigger = 4

func overlapping(files []*tableMeta, lo, hi []byte) (out []*tableMeta) {
	for _, f := range files {
		if bytes.Compare(f.largest, lo) >= 0 && bytes.Compare(f.smallest, hi) <= 0 {
			out = append(out, f)
		}
	}
	return out
}

func (db *DB) pick() *compaction {
	v := db.cur
	c := &compaction{}
	if len(v.levels[0]) >= l0Trigger {
		c.inputs[0] = v.levels[0]
	} else {
		limit := uint64(db.o.BaseBytes)
		for l := 1; l < numLevels-1; l, limit = l+1, limit*10 {
			var size uint64
			for _, f := range v.levels[l] {
				size += f.size
			}
			if size <= limit {
				continue
			}
			c.level = l
			f := v.levels[l][0]
			for _, g := range v.levels[l] {
				if db.cursor[l] == nil || bytes.Compare(g.smallest, db.cursor[l]) > 0 {
					f = g
					break
				}
			}
			c.inputs[0] = []*tableMeta{f}
			break
		}
	}
	if c.inputs[0] == nil {
		return nil
	}
	lo, hi := c.inputs[0][0].smallest, c.inputs[0][0].largest
	for _, f := range c.inputs[0] {
		if bytes.Compare(f.smallest, lo) < 0 {
			lo = f.smallest
		}
		if bytes.Compare(f.largest, hi) > 0 {
			hi = f.largest
		}
	}
	c.inputs[1] = overlapping(v.levels[c.level+1], lo, hi)
	return c
}

func (db *DB) compact(c *compaction) error {
	oldest := db.lastSeq
	for s := range db.snaps {
		oldest = min(oldest, s.seq)
	}
	v := db.cur // cannot change while this runs
	out := c.level + 1
	db.mu.Unlock()
	added, err := db.merge(c, v, oldest)
	db.mu.Lock()
	if err != nil {
		return err
	}
	db.cursor[c.level] = c.inputs[0][len(c.inputs[0])-1].largest
	db.stats.Compactions++
	for _, t := range added {
		db.stats.CompactedBytes += t.size
	}
	return db.install(slices.Concat(c.inputs[0], c.inputs[1]), out, added)
}

// merge writes the inputs to new tables, dropping versions no reader can see.
func (db *DB) merge(c *compaction, v *version, oldest uint64) (added []*tableMeta, err error) {
	var m mergeIter
	if c.level == 0 {
		for _, f := range c.inputs[0] {
			m.kids = append(m.kids, &tableIter{t: f.t})
		}
	} else {
		m.kids = append(m.kids, &levelIter{files: c.inputs[0]})
	}
	if len(c.inputs[1]) > 0 {
		m.kids = append(m.kids, &levelIter{files: c.inputs[1]})
	}
	var w *tableWriter
	var num uint64
	finish := func() error {
		if w == nil {
			return nil
		}
		t, err := db.finishTable(w, num)
		w = nil
		added = append(added, t)
		return err
	}
	var last []byte
	var shadowed bool // a version newer than this one is visible to every reader
	for m.First(); m.Valid(); m.Next() {
		k, t := m.Entry()
		fresh := last == nil || !bytes.Equal(k, last)
		if fresh {
			last, shadowed = k, false
		}
		drop := shadowed
		if t>>8 <= oldest {
			shadowed = true
			if byte(t) == kindDelete && !drop {
				drop = true // unless older data may remain below the output level
				for _, l := range v.levels[c.level+2:] {
					if len(overlapping(l, k, k)) > 0 {
						drop = false
					}
				}
			}
		}
		if drop {
			continue
		}
		// Never split one key across tables: levels must not overlap.
		if w != nil && fresh && w.size() >= uint64(db.o.TableBytes) {
			if err := finish(); err != nil {
				return nil, err
			}
		}
		if w == nil {
			db.mu.Lock()
			num = db.allocFile()
			db.mu.Unlock()
			if w, err = db.newTable(num); err != nil {
				return nil, err
			}
		}
		w.add(k, t, m.Value())
	}
	if err := m.Err(); err != nil {
		return nil, err
	}
	return added, finish()
}
