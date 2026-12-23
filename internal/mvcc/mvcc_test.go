package mvcc

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/Diptyajeet/tiny-distributed-db/internal/storage"
)

// harness applies commands directly, standing in for the replicated log.
type harness struct {
	t     *testing.T
	db    *storage.DB
	s     *Store
	index uint64
}

func newHarness(t *testing.T) *harness {
	db, err := storage.Open("db", storage.Options{FS: storage.NewMemFS(), Inline: true, MemtableBytes: 8 << 10, TableBytes: 4 << 10, BaseBytes: 16 << 10, BloomPrefix: BloomPrefix})
	if err != nil {
		t.Fatal(err)
	}
	s, _ := Open(db)
	return &harness{t: t, db: db, s: s}
}

func (h *harness) apply(cmd []byte) Result {
	h.t.Helper()
	h.index++
	b := &storage.Batch{}
	r, err := h.s.Apply(h.index, cmd, b)
	if err != nil {
		h.t.Fatal(err)
	}
	if err := h.db.Write(b, false); err != nil {
		h.t.Fatal(err)
	}
	return r.(Result)
}

func (h *harness) begin() *Tx { return h.s.Begin(h.index) }

func (h *harness) commit(tx *Tx) error {
	h.t.Helper()
	tx.Release()
	return h.apply(tx.Txn(0, 0, nil).Encode()).Err()
}

func (h *harness) get(tx *Tx, k string) string {
	h.t.Helper()
	v, ok, err := tx.Get([]byte(k))
	if err != nil {
		h.t.Fatal(err)
	}
	if !ok {
		return "<none>"
	}
	return string(v)
}

func (h *harness) want(tx *Tx, k, v string) {
	h.t.Helper()
	if got := h.get(tx, k); got != v {
		h.t.Fatalf("%s = %q, want %q", k, got, v)
	}
}

func (h *harness) set(kv ...string) {
	h.t.Helper()
	tx := h.begin()
	for i := 0; i < len(kv); i += 2 {
		tx.Put([]byte(kv[i]), []byte(kv[i+1]))
	}
	if err := h.commit(tx); err != nil {
		h.t.Fatal(err)
	}
}

func TestNoDirtyRead(t *testing.T) {
	h := newHarness(t)
	h.set("x", "1")
	w := h.begin()
	w.Put([]byte("x"), []byte("2"))
	h.want(w, "x", "2") // a transaction sees its own writes
	h.want(h.begin(), "x", "1")
}

func TestRepeatableReadAndNoPhantoms(t *testing.T) {
	h := newHarness(t)
	h.set("x", "1", "y", "1")
	r := h.begin()
	h.want(r, "x", "1")
	h.set("x", "2", "xx", "new")
	r.Release()
	h.want(r, "x", "1")
	n := 0
	r.Scan([]byte("x"), []byte("z"), func(_, _ []byte) (bool, error) { n++; return true, nil })
	if n != 2 {
		t.Fatalf("a row appeared in a repeated scan: %d rows", n)
	}
	h.want(h.begin(), "x", "2")
}

func TestNoLostUpdate(t *testing.T) {
	h := newHarness(t)
	h.set("n", "10")
	a, b := h.begin(), h.begin()
	h.want(a, "n", "10")
	h.want(b, "n", "10")
	a.Put([]byte("n"), []byte("11"))
	b.Put([]byte("n"), []byte("12"))
	if err := h.commit(b); err != nil {
		t.Fatalf("the first to commit must win: %v", err)
	}
	if err := h.commit(a); !errors.Is(err, ErrConflict) {
		t.Fatalf("second commit: %v, want a conflict", err)
	}
	h.want(h.begin(), "n", "12")
}

func TestConflictOnInsertAndDelete(t *testing.T) {
	h := newHarness(t)
	a, b := h.begin(), h.begin()
	a.Put([]byte("k"), []byte("a"))
	b.Put([]byte("k"), []byte("b"))
	if err := errors.Join(h.commit(a)); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(h.commit(b), ErrConflict) {
		t.Fatal("two concurrent inserts of one key both succeeded")
	}
	a, b = h.begin(), h.begin()
	a.Delete([]byte("k"))
	b.Put([]byte("k"), []byte("b"))
	if err := h.commit(a); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(h.commit(b), ErrConflict) {
		t.Fatal("an update of a deleted key succeeded")
	}
}

// Snapshot isolation allows write skew. This documents the behaviour, and
// shows that tracked reads (used by single statements) prevent it.
func TestWriteSkew(t *testing.T) {
	for _, tracked := range []bool{false, true} {
		h := newHarness(t)
		h.set("alice", "on", "bob", "on")
		a, b := h.begin(), h.begin()
		a.TrackReads, b.TrackReads = tracked, tracked
		h.want(a, "bob", "on")
		h.want(b, "alice", "on")
		a.Put([]byte("alice"), []byte("off"))
		b.Put([]byte("bob"), []byte("off"))
		if err := h.commit(a); err != nil {
			t.Fatal(err)
		}
		if err := h.commit(b); errors.Is(err, ErrConflict) != tracked {
			t.Fatalf("tracked=%v: %v", tracked, err)
		}
	}
}

func TestTrackedScanDetectsPhantom(t *testing.T) {
	h := newHarness(t)
	h.set("a1", "x")
	tx := h.begin()
	tx.TrackReads = true
	tx.Scan([]byte("a"), []byte("b"), func(_, _ []byte) (bool, error) { return true, nil })
	tx.Put([]byte("count"), []byte("1"))
	h.set("a2", "x")
	if !errors.Is(h.commit(tx), ErrConflict) {
		t.Fatal("a row inserted into a scanned range went unnoticed")
	}
}

func TestUndoRestoresOwnWrites(t *testing.T) {
	h := newHarness(t)
	h.set("a", "0")
	tx := h.begin()
	tx.Put([]byte("a"), []byte("1"))
	m := tx.Mark()
	tx.Put([]byte("a"), []byte("2"))
	tx.Put([]byte("b"), []byte("2"))
	tx.Delete([]byte("a"))
	tx.Undo(m)
	h.want(tx, "a", "1")
	h.want(tx, "b", "<none>")
	if len(tx.Txn(0, 0, nil).Writes) != 1 {
		t.Fatal("undone writes would be committed")
	}
}

func TestRetriedRequestAppliesOnce(t *testing.T) {
	h := newHarness(t)
	id := h.apply(EncodeNewSession()).Version
	send := func(seq uint64, v string) Result {
		tx := h.begin()
		tx.Put([]byte("k"), []byte(v))
		tx.Release()
		return h.apply(tx.Txn(id, seq, []byte("reply "+v)).Encode())
	}
	first := send(1, "one")
	h.set("k", "changed by someone else")
	if r := send(1, "one"); !r.Replay || r.Reply != "reply one" || r.Version != first.Version {
		t.Fatalf("retry: %+v", r)
	}
	h.want(h.begin(), "k", "changed by someone else")
	if r := send(2, "two"); r.Status != OK || r.Replay {
		t.Fatalf("%+v", r)
	}
	if r := send(1, "one"); r.Status != StaleRequest {
		t.Fatalf("old sequence number: %+v", r)
	}
	if r := h.apply(EncodeProbe(id, 2)); !r.Replay || r.Reply != "reply two" {
		t.Fatalf("probe: %+v", r)
	}
	if r := h.apply(EncodeProbe(id, 3)); r.Status != NotApplied {
		t.Fatalf("probe: %+v", r)
	}
	if r := h.apply((&Txn{Snapshot: h.index, Session: 999, Seq: 1}).Encode()); r.Status != NoSession {
		t.Fatalf("unknown session: %+v", r)
	}
}

func TestLeastRecentlyUsedSessionIsEvicted(t *testing.T) {
	h := newHarness(t)
	first := h.apply(EncodeNewSession()).Version
	second := h.apply(EncodeNewSession()).Version
	h.apply((&Txn{Snapshot: h.index, Session: first, Seq: 1}).Encode())
	for range MaxSessions - 1 {
		h.apply(EncodeNewSession())
	}
	if s, _ := h.s.Session(first); s == nil {
		t.Fatal("a recently used session was evicted")
	}
	if s, _ := h.s.Session(second); s != nil {
		t.Fatal("session count is not bounded")
	}
}

func TestOldSnapshotFailsAfterGC(t *testing.T) {
	h := newHarness(t)
	h.set("k", "1")
	old := h.begin()
	old.Put([]byte("other"), []byte("x"))
	h.set("k", "2")
	h.apply(EncodeGC(h.index, 1000))
	if _, _, err := old.Get([]byte("k")); !errors.Is(err, ErrTooOld) {
		t.Fatalf("read below the watermark: %v", err)
	}
	if err := h.commit(old); !errors.Is(err, ErrTooOld) {
		t.Fatalf("commit below the watermark: %v", err)
	}
	h.want(h.begin(), "k", "2")
}

// TestRandomHistoryMatchesModel compares reads at every live version with a
// full copy of each past state, while garbage collection runs in small steps.
func TestRandomHistoryMatchesModel(t *testing.T) {
	h := newHarness(t)
	r := rand.New(rand.NewSource(3))
	keys := make([][]byte, 60)
	for i := range keys {
		keys[i] = make([]byte, 1+r.Intn(4))
		for j := range keys[i] {
			keys[i][j] = []byte{0, 1, 0xff, 'a'}[r.Intn(4)] // stress key escaping
		}
	}
	type state map[string]string
	history := map[uint64]state{0: {}}
	cur := state{}
	watermark, removed := uint64(0), 0
	for range 6000 {
		if r.Intn(20) == 0 {
			watermark = max(watermark, h.index-min(h.index, uint64(r.Intn(40))))
			removed += h.apply(EncodeGC(watermark, uint64(1+r.Intn(30)))).Removed
		} else {
			tx := h.begin()
			next := state{}
			for k, v := range cur {
				next[k] = v
			}
			for range r.Intn(5) {
				k := keys[r.Intn(len(keys))]
				if r.Intn(3) == 0 {
					tx.Delete(k)
					delete(next, string(k))
				} else {
					v := fmt.Sprint(h.index, "-", r.Intn(100))
					tx.Put(k, []byte(v))
					next[string(k)] = v
				}
			}
			if r.Intn(4) == 0 { // reads must merge buffered writes with storage
				checkState(t, tx, next, keys, r)
			}
			if err := h.commit(tx); err != nil {
				t.Fatal(err)
			}
			cur = next
		}
		history[h.index] = cur
		v := watermark + uint64(r.Int63n(int64(h.index-watermark+1)))
		tx := h.s.Begin(v)
		checkState(t, tx, history[v], keys, r)
		tx.Release()
	}
	if removed < 1000 {
		t.Fatalf("garbage collection removed only %d versions", removed)
	}
	// Once fully collected, exactly one version of each live key remains.
	for h.apply(EncodeGC(h.index, 1000)).More {
	}
	h.apply(EncodeGC(h.index, 1000))
	it, _ := h.db.NewIter(storage.IterOptions{Lower: []byte("dv"), Upper: []byte("dw")})
	n := 0
	for it.First(); it.Valid(); it.Next() {
		n++
	}
	it.Close()
	if n != len(cur) {
		t.Fatalf("%d versions remain for %d live keys", n, len(cur))
	}
}

func checkState(t *testing.T, tx *Tx, want map[string]string, keys [][]byte, r *rand.Rand) {
	t.Helper()
	k := keys[r.Intn(len(keys))]
	v, ok, err := tx.Get(k)
	if w, exists := want[string(k)]; err != nil || ok != exists || string(v) != w {
		t.Fatalf("get %q at %d: %q %v %v, want %q %v", k, tx.Snapshot, v, ok, err, w, exists)
	}
	lo, hi := keys[r.Intn(len(keys))], keys[r.Intn(len(keys))]
	var exp, got []string
	for k := range want {
		if k >= string(lo) && k < string(hi) {
			exp = append(exp, k)
		}
	}
	slices.Sort(exp)
	err = tx.Scan(lo, hi, func(k, v []byte) (bool, error) {
		if want[string(k)] != string(v) {
			t.Fatalf("scan at %d: %q = %q", tx.Snapshot, k, v)
		}
		got = append(got, string(k))
		return true, nil
	})
	if err != nil || !slices.Equal(got, exp) {
		t.Fatalf("scan [%q, %q) at %d: %q, want %q (%v)", lo, hi, tx.Snapshot, got, exp, err)
	}
}

func FuzzVersionKeyOrder(f *testing.F) {
	f.Add([]byte("a"), []byte("a\x00"), uint64(1), uint64(2))
	f.Add([]byte{0}, []byte{0, 0xff}, uint64(5), uint64(5))
	f.Fuzz(func(t *testing.T, a, b []byte, va, vb uint64) {
		k, v, err := splitVersionKey(versionKey(a, va))
		if err != nil || !bytes.Equal(k, a) || v != va {
			t.Fatalf("round trip of %q@%d gave %q@%d %v", a, va, k, v, err)
		}
		want := bytes.Compare(a, b)
		if want == 0 {
			want = -bytes.Compare(u64(va), u64(vb))
		}
		if got := bytes.Compare(versionKey(a, va), versionKey(b, vb)); got != want {
			t.Fatalf("order of %q@%d and %q@%d: %d, want %d", a, va, b, vb, got, want)
		}
		if bytes.Compare(a, b) < 0 && bytes.Compare(versionKey(a, va), lowerBound(b)) >= 0 {
			t.Fatal("lowerBound is above a smaller key")
		}
	})
}

func FuzzDecodeCommand(f *testing.F) {
	f.Add((&Txn{Snapshot: 3, Session: 1, Seq: 2, Writes: []Write{{Key: []byte("k")}}, Checks: []Span{{Start: []byte("a")}}}).Encode())
	f.Fuzz(func(t *testing.T, b []byte) {
		if tx, err := decodeTxn(b); err == nil {
			if again, err := decodeTxn(tx.Encode()[1:]); err != nil || again.Snapshot != tx.Snapshot || len(again.Writes) != len(tx.Writes) {
				t.Fatalf("round trip failed: %v", err)
			}
		}
	})
}
