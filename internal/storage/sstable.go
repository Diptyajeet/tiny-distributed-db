package storage

import (
	"bytes"
	"container/list"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"sort"
	"sync"
)

// SSTable layout:
//
//	data block*  | index block | bloom block | footer
//
// Each block ends in a crc32c. The footer has a fixed size, its own checksum
// and a magic number, so a truncated file is always detected.
const (
	blockTarget = 4 << 10
	footerSize  = 8*4 + 4 + 8
	tableMagic  = 0x74696e7964623031 // "tinydb01"
)

type tableWriter struct {
	f          File
	buf        []byte // current data block
	lastKey    []byte
	lastTr     uint64
	index      []byte
	blocks     uint64
	off        uint64
	hashes     []uint64
	prefix     func([]byte) []byte
	lastPrefix uint64
	first      []byte
	n          int
	err        error
}

func (w *tableWriter) add(key []byte, trailer uint64, val []byte) {
	shared := 0
	if len(w.buf) > 0 {
		for shared < len(key) && shared < len(w.lastKey) && key[shared] == w.lastKey[shared] {
			shared++
		}
	}
	if w.n == 0 {
		w.first = append([]byte(nil), key...)
	}
	if w.n == 0 || !bytes.Equal(key, w.lastKey) {
		w.hashes = append(w.hashes, bloomHash(key))
		if w.prefix != nil {
			if p := w.prefix(key); p != nil {
				if h := bloomHash(p); h != w.lastPrefix {
					w.hashes, w.lastPrefix = append(w.hashes, h), h
				}
			}
		}
	}
	w.buf = binary.AppendUvarint(w.buf, uint64(shared))
	w.buf = appendBytes(w.buf, key[shared:])
	w.buf = binary.LittleEndian.AppendUint64(w.buf, trailer)
	w.buf = appendBytes(w.buf, val)
	w.lastKey = append(w.lastKey[:0], key...)
	w.lastTr = trailer
	w.n++
	if len(w.buf) >= blockTarget {
		w.finishBlock()
	}
}

func (w *tableWriter) writeBlock(b []byte) (off, n uint64) {
	b = binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, crcTable))
	if w.err == nil {
		_, w.err = w.f.Write(b)
	}
	off = w.off
	w.off += uint64(len(b))
	return off, uint64(len(b))
}

func (w *tableWriter) finishBlock() {
	if len(w.buf) == 0 {
		return
	}
	off, n := w.writeBlock(w.buf)
	w.index = appendBytes(w.index, w.lastKey)
	w.index = binary.LittleEndian.AppendUint64(w.index, w.lastTr)
	w.index = binary.AppendUvarint(w.index, off)
	w.index = binary.AppendUvarint(w.index, n)
	w.blocks++
	w.buf = w.buf[:0]
}

func (w *tableWriter) size() uint64 { return w.off + uint64(len(w.buf)) }

// finish writes the index, bloom filter and footer, then syncs the file.
func (w *tableWriter) finish() (size uint64, err error) {
	w.finishBlock()
	ioff, in := w.writeBlock(w.index)
	boff, bn := w.writeBlock(buildBloom(w.hashes))
	var ft []byte
	for _, v := range []uint64{ioff, in, boff, bn} {
		ft = binary.LittleEndian.AppendUint64(ft, v)
	}
	ft = binary.LittleEndian.AppendUint32(ft, crc32.Checksum(ft, crcTable))
	ft = binary.LittleEndian.AppendUint64(ft, tableMagic)
	if w.err == nil {
		_, w.err = w.f.Write(ft)
	}
	if w.err == nil {
		w.err = w.f.Sync()
	}
	return w.off + uint64(len(ft)), w.err
}

type indexEntry struct {
	last    []byte
	trailer uint64
	off, n  uint64
}

type table struct {
	num   uint64
	f     File
	index []indexEntry
	bloom []byte
	cache *blockCache
}

func openTable(f File, num uint64, cache *blockCache) (*table, error) {
	t := &table{num: num, f: f, cache: cache}
	size, err := f.Size()
	if err != nil {
		return nil, err
	}
	bad := func(what string) error { return fmt.Errorf("%w: table %d: %s", ErrCorrupt, num, what) }
	if size < footerSize {
		return nil, bad("too short")
	}
	ft := make([]byte, footerSize)
	if n, err := f.ReadAt(ft, size-footerSize); n != footerSize {
		return nil, err
	}
	if binary.LittleEndian.Uint64(ft[36:]) != tableMagic || binary.LittleEndian.Uint32(ft[32:]) != crc32.Checksum(ft[:32], crcTable) {
		return nil, bad("footer")
	}
	u := func(i int) uint64 { return binary.LittleEndian.Uint64(ft[i*8:]) }
	idx, err := t.readBlock(u(0), u(1))
	if err != nil {
		return nil, err
	}
	d := decoder{p: idx}
	for len(d.p) > 0 {
		t.index = append(t.index, indexEntry{d.bytes(), d.u64(), d.uvarint(), d.uvarint()})
	}
	if d.err != nil {
		return nil, d.err
	}
	t.bloom, err = t.readBlock(u(2), u(3))
	return t, err
}

func (t *table) readBlock(off, n uint64) ([]byte, error) {
	if n < 4 {
		return nil, fmt.Errorf("%w: table %d: block size", ErrCorrupt, t.num)
	}
	b := make([]byte, n)
	if got, err := t.f.ReadAt(b, int64(off)); uint64(got) != n {
		return nil, fmt.Errorf("table %d: read block: %w", t.num, err)
	}
	body := b[:n-4]
	if crc32.Checksum(body, crcTable) != binary.LittleEndian.Uint32(b[n-4:]) {
		return nil, fmt.Errorf("%w: table %d: block checksum at %d", ErrCorrupt, t.num, off)
	}
	return body, nil
}

type blockEntry struct {
	key     []byte
	trailer uint64
	val     []byte
}

func (t *table) block(i int) ([]blockEntry, error) {
	id := blockID{t.num, i}
	if b := t.cache.get(id); b != nil {
		return b, nil
	}
	raw, err := t.readBlock(t.index[i].off, t.index[i].n)
	if err != nil {
		return nil, err
	}
	var out []blockEntry
	var prev []byte
	d := decoder{p: raw}
	for len(d.p) > 0 {
		shared := d.uvarint()
		rest := d.bytes()
		tr := d.u64()
		val := d.bytes()
		if d.err != nil || shared > uint64(len(prev)) {
			return nil, fmt.Errorf("%w: table %d: block %d", ErrCorrupt, t.num, i)
		}
		key := rest
		if shared > 0 {
			key = make([]byte, 0, int(shared)+len(rest))
			key = append(append(key, prev[:shared]...), rest...)
		}
		out = append(out, blockEntry{key, tr, val})
		prev = key
	}
	t.cache.put(id, out, len(raw)*2)
	return out, nil
}

type tableIter struct {
	t   *table
	bi  int
	blk []blockEntry
	pos int
	err error
}

func (i *tableIter) load(b int) {
	i.bi, i.pos, i.blk = b, 0, nil
	if b < len(i.t.index) && i.err == nil {
		i.blk, i.err = i.t.block(b)
	}
}

func (i *tableIter) First() { i.load(0) }

func (i *tableIter) SeekGE(k []byte, tr uint64) {
	idx := i.t.index
	i.load(sort.Search(len(idx), func(j int) bool {
		return compareEntry(idx[j].last, idx[j].trailer, k, tr) >= 0
	}))
	i.pos = sort.Search(len(i.blk), func(j int) bool {
		return compareEntry(i.blk[j].key, i.blk[j].trailer, k, tr) >= 0
	})
}

func (i *tableIter) Next() {
	if i.pos++; i.pos >= len(i.blk) {
		i.load(i.bi + 1)
	}
}

func (i *tableIter) Valid() bool             { return i.err == nil && i.pos < len(i.blk) }
func (i *tableIter) Entry() ([]byte, uint64) { return i.blk[i.pos].key, i.blk[i.pos].trailer }
func (i *tableIter) Value() []byte           { return i.blk[i.pos].val }
func (i *tableIter) Err() error              { return i.err }

// Bloom filter: 10 bits per key and 7 probes gives roughly 1% false positives.

func bloomHash(b []byte) uint64 {
	h := uint64(14695981039346656037)
	for _, c := range b {
		h = (h ^ uint64(c)) * 1099511628211
	}
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	return h ^ h>>33
}

func buildBloom(hashes []uint64) []byte {
	bits := uint64(max(64, len(hashes)*10))
	out := make([]byte, (bits+7)/8)
	bits = uint64(len(out)) * 8
	for _, h := range hashes {
		d := h>>17 | h<<47
		for range 7 {
			out[h%bits/8] |= 1 << (h % bits % 8)
			h += d
		}
	}
	return out
}

func bloomMayContain(f, key []byte) bool {
	h, bits := bloomHash(key), uint64(len(f))*8
	d := h>>17 | h<<47
	for range 7 {
		if f[h%bits/8]&(1<<(h%bits%8)) == 0 {
			return false
		}
		h += d
	}
	return true
}

// blockCache is a byte-bounded LRU of decoded blocks.
type blockCache struct {
	mu        sync.Mutex
	cap, used int
	lru       list.List
	m         map[blockID]*list.Element
}

type blockID struct {
	table uint64
	block int
}

type cached struct {
	id   blockID
	blk  []blockEntry
	size int
}

func newBlockCache(capacity int) *blockCache {
	return &blockCache{cap: capacity, m: map[blockID]*list.Element{}}
}

func (c *blockCache) get(id blockID) []blockEntry {
	c.mu.Lock()
	defer c.mu.Unlock()
	e := c.m[id]
	if e == nil {
		return nil
	}
	c.lru.MoveToFront(e)
	return e.Value.(*cached).blk
}

func (c *blockCache) put(id blockID, b []blockEntry, size int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.m[id] != nil {
		return
	}
	c.m[id] = c.lru.PushFront(&cached{id, b, size})
	c.used += size
	for c.used > c.cap && c.lru.Len() > 1 {
		e := c.lru.Back()
		v := c.lru.Remove(e).(*cached)
		delete(c.m, v.id)
		c.used -= v.size
	}
}
