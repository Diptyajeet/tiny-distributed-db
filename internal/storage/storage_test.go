package storage

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
)

func small(fs FS, inline bool) Options {
	return Options{FS: fs, MemtableBytes: 8 << 10, TableBytes: 4 << 10, BaseBytes: 16 << 10, CacheBytes: 32 << 10, Inline: inline,
		BloomPrefix: func(k []byte) []byte { return k[:min(len(k), 2)] }}
}

type model map[string]string

func (m model) clone() model {
	c := make(model, len(m))
	for k, v := range m {
		c[k] = v
	}
	return c
}

func (m model) keys(lo, hi string) []string {
	var ks []string
	for k := range m {
		if k >= lo && (hi == "" || k < hi) {
			ks = append(ks, k)
		}
	}
	sort.Strings(ks)
	return ks
}

type reader interface {
	Get([]byte) ([]byte, error)
	NewIter(IterOptions) (*Iter, error)
}

func checkScan(r reader, m model, lo, hi string) error {
	o := IterOptions{Lower: []byte(lo)}
	if hi != "" {
		o.Upper = []byte(hi)
	}
	it, err := r.NewIter(o)
	if err != nil {
		return err
	}
	defer it.Close()
	ks := m.keys(lo, hi)
	i := 0
	for it.First(); it.Valid(); it.Next() {
		if i >= len(ks) || string(it.Key()) != ks[i] || string(it.Value()) != m[ks[i]] {
			return fmt.Errorf("scan [%q,%q) entry %d: got %q", lo, hi, i, it.Key())
		}
		i++
	}
	if it.Err() == nil && i != len(ks) {
		return fmt.Errorf("scan [%q,%q): got %d keys, want %d", lo, hi, i, len(ks))
	}
	return it.Err()
}

func checkGet(r reader, m model, k string) error {
	v, err := r.Get([]byte(k))
	want, ok := m[k]
	if ok && (err != nil || string(v) != want) || !ok && !errors.Is(err, ErrNotFound) {
		return fmt.Errorf("get %q: got %q, %v; want %q, present=%v", k, v, err, want, ok)
	}
	return nil
}

func randKey(r *rand.Rand) string { return fmt.Sprintf("%02d/%03d", r.Intn(10), r.Intn(300)) }

func TestRandomOperationsMatchModel(t *testing.T) {
	const ops = 120_000
	for _, tc := range []struct {
		name   string
		inline bool
		disk   bool
	}{{"inline", true, false}, {"background", false, false}, {"disk", false, true}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var fs FS = NewMemFS()
			dir := "db"
			if tc.disk {
				fs, dir = OS, t.TempDir()
			}
			opts := small(fs, tc.inline)
			if tc.disk {
				opts.MemtableBytes = 64 << 10 // real fsyncs are slow
			}
			r := rand.New(rand.NewSource(42))
			db, err := Open(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			m := model{}
			type snap struct {
				s *Snapshot
				m model
			}
			var snaps []snap
			var compactions uint64
			for n := 0; n < ops; {
				switch p := r.Intn(1000); {
				case p < 550:
					var b Batch
					for range 1 + r.Intn(6) {
						k := randKey(r)
						if r.Intn(3) == 0 {
							b.Delete([]byte(k))
							delete(m, k)
						} else {
							v := strings.Repeat(string(rune('a'+r.Intn(26))), r.Intn(60))
							b.Put([]byte(k), []byte(v))
							m[k] = v
						}
						n++
					}
					must(db.Write(&b, r.Intn(200) == 0))
				case p < 970:
					must(checkGet(db, m, randKey(r)))
					if len(snaps) > 0 {
						s := snaps[r.Intn(len(snaps))]
						must(checkGet(s.s, s.m, randKey(r)))
					}
					n++
				case p < 990:
					lo := randKey(r)
					must(checkScan(db, m, lo, lo+"~"))
					must(checkScan(db, m, lo[:1], lo))
					n++
				case p < 996:
					// Prefix iterators may skip tables but never a match.
					pre := randKey(r)[:2]
					it, err := db.NewIter(IterOptions{Lower: []byte(pre), Upper: []byte(pre + "~"), Prefix: []byte(pre)})
					must(err)
					c := 0
					for it.First(); it.Valid(); it.Next() {
						c++
					}
					must(it.Close())
					if c != len(m.keys(pre, pre+"~")) {
						t.Fatalf("prefix scan %s: got %d", pre, c)
					}
					n++
				case p < 998 && len(snaps) < 3:
					snaps = append(snaps, snap{db.NewSnapshot(), m.clone()})
				case p < 999 && len(snaps) > 0:
					must(checkScan(snaps[0].s, snaps[0].m, "", ""))
					snaps[0].s.Close()
					snaps = snaps[1:]
				case r.Intn(10) == 0:
					for _, s := range snaps {
						s.s.Close()
					}
					snaps = nil
					compactions += db.Stats().Compactions
					must(db.Close())
					db, err = Open(dir, opts)
					must(err)
					must(checkScan(db, m, "", ""))
				}
			}
			must(db.Flush())
			must(checkScan(db, m, "", ""))
			compactions += db.Stats().Compactions
			must(db.Close())
			if compactions < 20 {
				t.Fatalf("only %d compactions: the workload is too small to prove anything", compactions)
			}
		})
	}
}

// crashRun writes numbered batches until the file system fails, then returns
// how many were attempted and the newest one acknowledged with sync.
func crashRun(fs *MemFS, r *rand.Rand, states *[]model, from int, batches int) (attempted, acked int) {
	attempted, acked = from, from
	db, err := Open("db", small(fs, true))
	if err != nil {
		return
	}
	for i := from + 1; i <= from+batches; i++ {
		m := (*states)[i-1].clone()
		var b Batch
		b.Put([]byte("batch"), []byte(fmt.Sprint(i)))
		m["batch"] = fmt.Sprint(i)
		for range r.Intn(8) {
			k := randKey(r)
			if r.Intn(4) == 0 {
				b.Delete([]byte(k))
				delete(m, k)
			} else {
				v := fmt.Sprint(i, strings.Repeat("x", r.Intn(150)))
				b.Put([]byte(k), []byte(v))
				m[k] = v
			}
		}
		*states = append((*states)[:i], m)
		sync := r.Intn(3) == 0
		attempted = i
		if db.Write(&b, sync) != nil {
			return
		}
		if sync {
			acked = i
		}
	}
	return
}

func recovered(db *DB, states []model, acked, attempted int) (int, error) {
	n := 0
	if v, err := db.Get([]byte("batch")); err == nil {
		fmt.Sscan(string(v), &n)
	} else if !errors.Is(err, ErrNotFound) {
		return 0, err
	}
	if n < acked || n > attempted {
		return n, fmt.Errorf("recovered batch %d, want between %d (acknowledged) and %d", n, acked, attempted)
	}
	return n, checkScan(db, states[n], "", "")
}

// TestCrashAtEveryPoint cuts power at every write, sync, create, rename and
// remove of a workload that flushes and compacts, and again during recovery.
func TestCrashAtEveryPoint(t *testing.T) {
	const batches = 420
	fs := NewMemFS()
	states := []model{{}}
	if n, _ := crashRun(fs, rand.New(rand.NewSource(7)), &states, 0, batches); n != batches {
		t.Fatal("dry run failed")
	}
	total := fs.Ops()
	const shards = 8
	for shard := range shards {
		t.Run(fmt.Sprint("shard", shard), func(t *testing.T) {
			t.Parallel()
			for point := 1 + shard; point <= total+1; point += shards {
				for variant := range 3 {
					if err := crashOnce(point, variant, batches); err != nil {
						t.Fatalf("crash point %d variant %d: %v", point, variant, err)
					}
				}
			}
		})
	}
	t.Logf("%d crash points", total)
}

func crashOnce(point, variant, batches int) error {
	fs := NewMemFS()
	states := []model{{}}
	r := rand.New(rand.NewSource(int64(point*10 + variant)))
	fs.CrashAfter(point, r.Intn(64))
	attempted, acked := crashRun(fs, rand.New(rand.NewSource(7)), &states, 0, batches)
	var cr *rand.Rand // variant 0 loses everything unsynced
	if variant > 0 {
		cr = r
	}
	fs = fs.Crash(cr)
	if variant == 2 { // crash again while recovering
		fs.CrashAfter(1+r.Intn(12), r.Intn(64))
		if db, err := Open("db", small(fs, true)); err == nil {
			db.Close()
		} else if !errors.Is(err, ErrCrashed) {
			return fmt.Errorf("first recovery: %w", err)
		}
		fs = fs.Crash(cr)
	}
	db, err := Open("db", small(fs, true))
	if err != nil {
		return fmt.Errorf("recovery: %w", err)
	}
	n, err := recovered(db, states, acked, attempted)
	if err != nil {
		return err
	}
	// The recovered database must accept writes and survive another crash.
	db.Close()
	states = states[:n+1]
	attempted, acked = crashRun(fs, r, &states, n, 20)
	if db, err = Open("db", small(fs.Crash(nil), true)); err != nil {
		return err
	}
	_, err = recovered(db, states, acked, attempted)
	return err
}

func TestConcurrentWritersAndReaders(t *testing.T) {
	db, err := Open("db", small(NewMemFS(), false))
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Go(func() {
			for i := range 400 {
				// Both keys always change together, so readers must see them equal.
				var b Batch
				v := []byte(fmt.Sprintf("%d-%d-%s", w, i, strings.Repeat("p", 40)))
				b.Put([]byte("a/pair"), v)
				b.Put([]byte("z/pair"), v)
				b.Put([]byte(fmt.Sprintf("w%d/%04d", w, i)), v)
				if err := db.Write(&b, i%10 == 0); err != nil {
					t.Error(err)
					return
				}
				s := db.NewSnapshot()
				x, _ := s.Get([]byte("a/pair"))
				y, _ := s.Get([]byte("z/pair"))
				s.Close()
				if !bytes.Equal(x, y) || x == nil {
					t.Errorf("torn batch visible: %q vs %q", x, y)
				}
			}
		})
	}
	wg.Wait()
	it, err := db.NewIter(IterOptions{Lower: []byte("w"), Upper: []byte("x")})
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for it.First(); it.Valid(); it.Next() {
		n++
	}
	if err := it.Close(); err != nil || n != 8*400 {
		t.Fatalf("got %d keys, %v", n, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

func corruptFile(t *testing.T, fs *MemFS, suffix string, off int) {
	t.Helper()
	for n, nd := range fs.files {
		if strings.HasSuffix(n, suffix) {
			nd.data[off] ^= 1
			return
		}
	}
	t.Fatal("no file with suffix", suffix)
}

func TestCorruptionIsReported(t *testing.T) {
	build := func() *MemFS {
		fs := NewMemFS()
		db, err := Open("db", small(fs, true))
		if err != nil {
			t.Fatal(err)
		}
		for i := range 50 {
			var b Batch
			b.Put([]byte(fmt.Sprintf("k%03d", i)), []byte("value"))
			if err := db.Write(&b, true); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
		db.Close()
		return fs
	}
	t.Run("table block", func(t *testing.T) {
		fs := build()
		corruptFile(t, fs, ".sst", 10)
		db, err := Open("db", small(fs, true))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Get([]byte("k001")); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("get: %v", err)
		}
		it, _ := db.NewIter(IterOptions{})
		it.First()
		if it.Valid() || !errors.Is(it.Close(), ErrCorrupt) {
			t.Fatal("iterator hid corruption")
		}
	})
	t.Run("table footer", func(t *testing.T) {
		fs := build()
		for n, nd := range fs.files {
			if strings.HasSuffix(n, ".sst") {
				nd.data = nd.data[:len(nd.data)-1]
			}
		}
		if _, err := Open("db", small(fs, true)); !errors.Is(err, ErrCorrupt) {
			t.Fatal(err)
		}
	})
	t.Run("manifest", func(t *testing.T) {
		fs := build()
		corruptFile(t, fs, manifestName, 9)
		if _, err := Open("db", small(fs, true)); !errors.Is(err, ErrCorrupt) {
			t.Fatal(err)
		}
	})
	t.Run("missing manifest", func(t *testing.T) {
		fs := build()
		fs.Remove(filepath.Join("db", manifestName))
		if _, err := Open("db", small(fs, true)); !errors.Is(err, ErrCorrupt) {
			t.Fatal(err)
		}
	})
}

// After one failed sync the kernel may have dropped dirty pages, so later
// syncs prove nothing. The database must stop instead of carrying on.
func TestFailedSyncIsSticky(t *testing.T) {
	fs := NewMemFS()
	db, err := Open("db", small(fs, true))
	if err != nil {
		t.Fatal(err)
	}
	var b Batch
	b.Put([]byte("k"), []byte("v"))
	fs.CrashAfter(2, 0) // the write succeeds and the sync fails
	if db.Write(&b, true) == nil {
		t.Fatal("write acknowledged without a sync")
	}
	fs.crashed = false
	if db.Write(&b, true) == nil {
		t.Fatal("database kept accepting writes after a failed sync")
	}
	if _, err := db.Get([]byte("k")); err == nil {
		t.Fatal("database kept serving reads after a failed sync")
	}
}

func TestBloomFilter(t *testing.T) {
	var hs []uint64
	for i := range 2000 {
		hs = append(hs, bloomHash([]byte(fmt.Sprint("in", i))))
	}
	f, fp := buildBloom(hs), 0
	for i := range 2000 {
		if !bloomMayContain(f, []byte(fmt.Sprint("in", i))) {
			t.Fatal("false negative")
		}
		if bloomMayContain(f, []byte(fmt.Sprint("out", i))) {
			fp++
		}
	}
	if fp > 60 {
		t.Fatalf("%d/2000 false positives", fp)
	}
}
