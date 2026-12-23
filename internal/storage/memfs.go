package storage

import (
	"errors"
	"io"
	"io/fs"
	"math/rand"
	"path"
	"path/filepath"
	"sort"
	"sync"
)

// ErrCrashed is returned by every MemFS operation after an injected crash.
var ErrCrashed = errors.New("memfs: crashed")

// MemFS is an in-memory file system that models what a power failure can do.
// File bytes survive a crash only once synced, and directory changes survive
// only once the directory is synced. Unsynced work may survive partially.
type MemFS struct {
	mu      sync.Mutex
	files   map[string]*inode // current view
	durable map[string]*inode // directory contents that survive a crash
	pending []dirOp           // directory changes since the last SyncDir
	crashed bool

	ops     int
	crashAt int // crash when ops reaches this value; 0 disables
	torn    int // bytes of the crashing write that still reach the file
}

type inode struct {
	data   []byte
	synced int
}

type dirOp struct {
	name string
	node *inode // nil means removed
}

func NewMemFS() *MemFS {
	return &MemFS{files: map[string]*inode{}, durable: map[string]*inode{}}
}

// CrashAfter makes the n-th mutating operation from now fail, and every
// operation after it. A crashing write first stores up to torn bytes.
func (m *MemFS) CrashAfter(n, torn int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.crashAt, m.torn = m.ops+n, torn
}

// Ops counts mutating operations so tests can enumerate crash points.
func (m *MemFS) Ops() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.ops
}

// Crash returns the file system as it might look after losing power now. The
// old value must no longer be used. A nil rng drops all unsynced work.
func (m *MemFS) Crash(rng *rand.Rand) *MemFS {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.crashed = true
	keep := 0
	if rng != nil {
		keep = rng.Intn(len(m.pending) + 1)
	}
	for _, op := range m.pending[:keep] {
		applyDirOp(m.durable, op)
	}
	names := make([]string, 0, len(m.durable))
	for n := range m.durable {
		names = append(names, n)
	}
	sort.Strings(names) // keep rng use deterministic
	out := NewMemFS()
	for _, n := range names {
		nd := m.durable[n]
		end := nd.synced
		if extra := len(nd.data) - end; rng != nil && extra > 0 {
			end += rng.Intn(extra + 1)
		}
		data := append([]byte(nil), nd.data[:end]...)
		if end > nd.synced && rng.Intn(4) == 0 {
			data[nd.synced+rng.Intn(end-nd.synced)] ^= 0x40 // a garbled sector
		}
		c := &inode{data: data, synced: len(data)}
		out.files[n], out.durable[n] = c, c
	}
	return out
}

func applyDirOp(dir map[string]*inode, op dirOp) {
	if op.node == nil {
		delete(dir, op.name)
	} else {
		dir[op.name] = op.node
	}
}

func clean(name string) string { return path.Clean(filepath.ToSlash(name)) }

// step accounts for one mutating operation. The caller holds mu.
func (m *MemFS) step() error {
	if m.crashed {
		return ErrCrashed
	}
	m.ops++
	if m.crashAt > 0 && m.ops >= m.crashAt {
		m.crashed = true
		return ErrCrashed
	}
	return nil
}

func (m *MemFS) change(op dirOp) {
	applyDirOp(m.files, op)
	m.pending = append(m.pending, op)
}

func (m *MemFS) MkdirAll(string) error { return nil }

func (m *MemFS) Create(name string) (File, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.step(); err != nil {
		return nil, err
	}
	n := &inode{}
	m.change(dirOp{clean(name), n})
	return &memFile{m, n}, nil
}

func (m *MemFS) Open(name string) (File, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.crashed {
		return nil, ErrCrashed
	}
	n := m.files[clean(name)]
	if n == nil {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
	}
	return &memFile{m, n}, nil
}

func (m *MemFS) Remove(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.step(); err != nil {
		return err
	}
	if m.files[clean(name)] == nil {
		return &fs.PathError{Op: "remove", Path: name, Err: fs.ErrNotExist}
	}
	m.change(dirOp{clean(name), nil})
	return nil
}

func (m *MemFS) Rename(from, to string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.step(); err != nil {
		return err
	}
	n := m.files[clean(from)]
	if n == nil {
		return &fs.PathError{Op: "rename", Path: from, Err: fs.ErrNotExist}
	}
	m.change(dirOp{clean(to), n})
	m.change(dirOp{clean(from), nil})
	return nil
}

func (m *MemFS) List(dir string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.crashed {
		return nil, ErrCrashed
	}
	var out []string
	for n := range m.files {
		if path.Dir(n) == clean(dir) {
			out = append(out, path.Base(n))
		}
	}
	sort.Strings(out)
	return out, nil
}

func (m *MemFS) SyncDir(string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.step(); err != nil {
		return err
	}
	for _, op := range m.pending {
		applyDirOp(m.durable, op)
	}
	m.pending = m.pending[:0]
	return nil
}

type memFile struct {
	fs *MemFS
	n  *inode
}

func (f *memFile) Write(p []byte) (int, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	was := f.fs.crashed
	if err := f.fs.step(); err != nil {
		if !was {
			f.n.data = append(f.n.data, p[:min(f.fs.torn, len(p))]...)
		}
		return 0, err
	}
	f.n.data = append(f.n.data, p...)
	return len(p), nil
}

func (f *memFile) ReadAt(p []byte, off int64) (int, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.fs.crashed {
		return 0, ErrCrashed
	}
	if off >= int64(len(f.n.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.n.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *memFile) Sync() error {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if err := f.fs.step(); err != nil {
		return err
	}
	f.n.synced = len(f.n.data)
	return nil
}

func (f *memFile) Size() (int64, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	return int64(len(f.n.data)), nil
}

func (f *memFile) Close() error { return nil }
