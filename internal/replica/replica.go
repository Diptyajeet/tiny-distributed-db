// Package replica joins the Raft core to local storage and a state machine. It
// has no goroutines or clock of its own: the real server and the simulator both
// drive this same code.
package replica

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"

	"github.com/Diptyajeet/tiny-distributed-db/internal/raft"
	"github.com/Diptyajeet/tiny-distributed-db/internal/storage"
)

// Key layout. Everything a node stores lives in one storage.DB, so one WAL
// orders Raft state and applied data, and a crash cannot separate them.
//
//	m/hard     term and vote
//	m/base     index and term of the last compacted entry
//	m/applied  index of the last applied entry
//	r<index>   log entry
//	d...       state machine data (the only part included in snapshots)
var (
	keyHard    = []byte("m/hard")
	keyBase    = []byte("m/base")
	keyApplied = []byte("m/applied")
)

const (
	logPrefix  = 'r'
	DataPrefix = 'd'
)

// StateMachine applies committed commands. Apply must be deterministic: its
// result and writes may depend only on index, data and earlier commands. All
// writes must go to b, under DataPrefix.
type StateMachine interface {
	Apply(index uint64, data []byte, b *storage.Batch) (result any, err error)
	// Restored is called after a snapshot replaces all data.
	Restored() error
}

type Config struct {
	ID      uint64
	Peers   []uint64
	Dir     string
	Storage storage.Options
	NewSM   func(*storage.DB) (StateMachine, error)
	Rand    func(n int) int

	ElectionTicks, HeartbeatTicks int
	// KeepEntries is how many applied entries to retain so that slow followers
	// can catch up without a snapshot. The default is 10000.
	KeepEntries uint64
	// OnReady observes each Ready before it is carried out. Used by checkers.
	OnReady func(*raft.Ready)
}

// Applied is the outcome of one committed entry.
type Applied struct {
	Index, Term uint64
	Result      any
}

// Output reports what Process completed.
type Output struct {
	Applied []Applied
	Reads   []uint64 // read IDs that may now be served from local state
	// Restored is set when a snapshot replaced the state machine.
	Restored bool
}

type Replica struct {
	cfg     Config
	db      *storage.DB
	sm      StateMachine
	node    *raft.Node
	applied uint64
	base    uint64
	waiting []raft.ReadState
	err     error
}

// Open recovers a replica from its directory.
func Open(cfg Config) (*Replica, error) {
	if cfg.KeepEntries == 0 {
		cfg.KeepEntries = 10000
	}
	db, err := storage.Open(cfg.Dir, cfg.Storage)
	if err != nil {
		return nil, err
	}
	r := &Replica{cfg: cfg, db: db}
	if err := r.load(); err != nil {
		db.Close()
		return nil, fmt.Errorf("replica %d: %w", cfg.ID, err)
	}
	return r, nil
}

func getU64s(db *storage.DB, key []byte, out ...*uint64) error {
	v, err := db.Get(key)
	if errors.Is(err, storage.ErrNotFound) {
		return nil
	} else if err != nil {
		return err
	}
	if len(v) != 8*len(out) {
		return fmt.Errorf("%w: %s", storage.ErrCorrupt, key)
	}
	for i, p := range out {
		*p = binary.BigEndian.Uint64(v[8*i:])
	}
	return nil
}

func u64s(vals ...uint64) []byte {
	var b []byte
	for _, v := range vals {
		b = binary.BigEndian.AppendUint64(b, v)
	}
	return b
}

func logKey(i uint64) []byte { return binary.BigEndian.AppendUint64([]byte{logPrefix}, i) }

func (r *Replica) load() (err error) {
	rc := raft.Config{ID: r.cfg.ID, Peers: r.cfg.Peers, Rand: r.cfg.Rand,
		ElectionTicks: r.cfg.ElectionTicks, HeartbeatTicks: r.cfg.HeartbeatTicks}
	if err := getU64s(r.db, keyHard, &rc.HardState.Term, &rc.HardState.Vote); err != nil {
		return err
	}
	if err := getU64s(r.db, keyBase, &rc.BaseIndex, &rc.BaseTerm); err != nil {
		return err
	}
	if err := getU64s(r.db, keyApplied, &rc.Applied); err != nil {
		return err
	}
	err = scan(r.db, logPrefix, func(k, v []byte) error {
		if len(k) != 9 || len(v) < 8 {
			return fmt.Errorf("%w: log entry", storage.ErrCorrupt)
		}
		e := raft.Entry{Index: binary.BigEndian.Uint64(k[1:]), Term: binary.BigEndian.Uint64(v)}
		if e.Index != rc.BaseIndex+uint64(len(rc.Entries))+1 {
			return fmt.Errorf("%w: gap in log at %d", storage.ErrCorrupt, e.Index)
		}
		if len(v) > 8 {
			e.Data = v[8:]
		}
		rc.Entries = append(rc.Entries, e)
		return nil
	})
	if err != nil {
		return err
	}
	if r.sm, err = r.cfg.NewSM(r.db); err != nil {
		return err
	}
	r.applied, r.base = rc.Applied, rc.BaseIndex
	r.node = raft.New(rc)
	return nil
}

func scan(db *storage.DB, prefix byte, fn func(k, v []byte) error) error {
	it, err := db.NewIter(storage.IterOptions{Lower: []byte{prefix}, Upper: []byte{prefix + 1}})
	if err != nil {
		return err
	}
	for it.First(); it.Valid(); it.Next() {
		if err := fn(it.Key(), it.Value()); err != nil {
			it.Close()
			return err
		}
	}
	return it.Close()
}

func (r *Replica) Tick()                        { r.node.Tick() }
func (r *Replica) Step(m raft.Message)          { r.node.Step(m) }
func (r *Replica) Campaign()                    { r.node.Campaign() }
func (r *Replica) Status() raft.Status          { return r.node.Status() }
func (r *Replica) Term(i uint64) (uint64, bool) { return r.node.Term(i) }
func (r *Replica) Entries() []raft.Entry        { return r.node.Entries() }
func (r *Replica) Leader() (uint64, bool)       { return r.node.Leader() }
func (r *Replica) DB() *storage.DB              { return r.db }
func (r *Replica) SM() StateMachine             { return r.sm }
func (r *Replica) Applied() uint64              { return r.applied }
func (r *Replica) ReadIndex(id uint64) error    { return r.node.ReadIndex(id) }
func (r *Replica) Close() error                 { return r.db.Close() }
func (r *Replica) Propose(data []byte) (index, term uint64, err error) {
	return r.node.Propose(data)
}

// Process carries out all outstanding Raft work, handing messages to send once
// the state they depend on is durable. After an error the replica must not be
// used again: reopen it from disk.
func (r *Replica) Process(send func(raft.Message)) (out Output, err error) {
	if r.err != nil {
		return out, r.err
	}
	defer func() { r.err = err }()
	for {
		rd := r.node.Ready()
		if rd.Empty() {
			r.node.Persisted()
			return out, r.compact()
		}
		if r.cfg.OnReady != nil {
			r.cfg.OnReady(&rd)
		}
		if err := r.persist(&rd); err != nil {
			return out, err
		}
		out.Restored = out.Restored || rd.Snapshot != nil
		r.node.Persisted()
		for _, m := range rd.Messages {
			if m.Type == raft.MsgSnap {
				if m.Snapshot, err = r.snapshot(); err != nil {
					return out, err
				}
			}
			send(m)
		}
		for _, e := range rd.Committed {
			res, err := r.apply(e)
			if err != nil {
				return out, fmt.Errorf("apply %d: %w", e.Index, err)
			}
			out.Applied = append(out.Applied, Applied{e.Index, e.Term, res})
		}
		r.waiting = append(r.waiting, rd.Reads...)
		rest := r.waiting[:0]
		for _, rs := range r.waiting {
			if rs.Index <= r.applied {
				out.Reads = append(out.Reads, rs.ID)
			} else {
				rest = append(rest, rs)
			}
		}
		r.waiting = rest
	}
}

func (r *Replica) persist(rd *raft.Ready) error {
	b := &storage.Batch{}
	if rd.Snapshot != nil {
		if err := r.restore(rd.Snapshot, b); err != nil {
			return err
		}
	}
	if rd.HardState != nil {
		b.Put(keyHard, u64s(rd.HardState.Term, rd.HardState.Vote))
	}
	if len(rd.Entries) > 0 {
		for _, e := range rd.Entries {
			b.Put(logKey(e.Index), append(u64s(e.Term), e.Data...))
		}
		// A conflicting suffix may have been longer than its replacement.
		if err := r.deleteLog(b, rd.Entries[len(rd.Entries)-1].Index+1); err != nil {
			return err
		}
	}
	if b.Len() == 0 {
		return nil
	}
	if err := r.db.Write(b, true); err != nil {
		return err
	}
	if rd.Snapshot != nil {
		r.applied, r.base = rd.Snapshot.Index, rd.Snapshot.Index
		return r.sm.Restored()
	}
	return nil
}

// deleteLog removes stored entries at or after from.
func (r *Replica) deleteLog(b *storage.Batch, from uint64) error {
	it, err := r.db.NewIter(storage.IterOptions{Lower: logKey(from), Upper: []byte{logPrefix + 1}})
	if err != nil {
		return err
	}
	for it.First(); it.Valid(); it.Next() {
		b.Delete(it.Key())
	}
	return it.Close()
}

// apply writes a command's effects and the new applied index in one batch. No
// sync is needed: the entry is already durable, and a crash replays it.
func (r *Replica) apply(e raft.Entry) (res any, err error) {
	if e.Index != r.applied+1 {
		return nil, fmt.Errorf("out of order after %d", r.applied)
	}
	b := &storage.Batch{}
	if e.Data != nil {
		if res, err = r.sm.Apply(e.Index, e.Data, b); err != nil {
			return nil, err
		}
	}
	b.Put(keyApplied, u64s(e.Index))
	if err := r.db.Write(b, false); err != nil {
		return nil, err
	}
	r.applied = e.Index
	return res, nil
}

func (r *Replica) compact() error {
	if r.applied-r.base < 2*r.cfg.KeepEntries {
		return nil
	}
	to := r.applied - r.cfg.KeepEntries
	term, _ := r.node.Term(to)
	b := &storage.Batch{}
	for i := r.base + 1; i <= to; i++ {
		b.Delete(logKey(i))
	}
	b.Put(keyBase, u64s(to, term))
	if err := r.db.Write(b, false); err != nil {
		return err
	}
	r.node.Compact(to)
	r.base = to
	return nil
}

// snapshot serialises all data as of the last applied entry.
func (r *Replica) snapshot() (*raft.Snapshot, error) {
	term, ok := r.node.Term(r.applied)
	if !ok {
		return nil, fmt.Errorf("term of applied entry %d is unknown", r.applied)
	}
	data := make([]byte, 4)
	err := scan(r.db, DataPrefix, func(k, v []byte) error {
		data = binary.AppendUvarint(data, uint64(len(k)))
		data = append(data, k...)
		data = binary.AppendUvarint(data, uint64(len(v)))
		data = append(data, v...)
		return nil
	})
	binary.BigEndian.PutUint32(data, crc32.ChecksumIEEE(data[4:]))
	return &raft.Snapshot{Index: r.applied, Term: term, Data: data}, err
}

// restore replaces the log and all data in one atomic batch.
func (r *Replica) restore(s *raft.Snapshot, b *storage.Batch) error {
	if len(s.Data) < 4 || crc32.ChecksumIEEE(s.Data[4:]) != binary.BigEndian.Uint32(s.Data) {
		return fmt.Errorf("%w: snapshot checksum", storage.ErrCorrupt)
	}
	for _, p := range []byte{logPrefix, DataPrefix} {
		if err := scan(r.db, p, func(k, _ []byte) error { b.Delete(k); return nil }); err != nil {
			return err
		}
	}
	d := s.Data[4:]
	next := func() ([]byte, error) {
		n, w := binary.Uvarint(d)
		if w <= 0 || uint64(len(d)-w) < n {
			return nil, fmt.Errorf("%w: snapshot", storage.ErrCorrupt)
		}
		v := d[w : w+int(n)]
		d = d[w+int(n):]
		return v, nil
	}
	for len(d) > 0 {
		k, err := next()
		if err != nil {
			return err
		}
		v, err := next()
		if err != nil {
			return err
		}
		b.Put(k, v)
	}
	b.Put(keyBase, u64s(s.Index, s.Term))
	b.Put(keyApplied, u64s(s.Index))
	return nil
}
