package storage

import (
	"encoding/binary"
	"fmt"
)

const (
	kindDelete = 0
	kindPut    = 1
)

// Batch is a group of changes applied atomically and in order.
type Batch struct {
	ops  []op
	size int
}

type op struct {
	kind     byte
	key, val []byte
}

func (b *Batch) Put(key, val []byte) {
	b.ops = append(b.ops, op{kindPut, append([]byte(nil), key...), append([]byte(nil), val...)})
	b.size += len(key) + len(val) + 16
}

func (b *Batch) Delete(key []byte) {
	b.ops = append(b.ops, op{kindDelete, append([]byte(nil), key...), nil})
	b.size += len(key) + 16
}

func (b *Batch) Len() int { return len(b.ops) }

func (b *Batch) encode(seq uint64) []byte {
	out := make([]byte, 0, b.size+16)
	out = binary.LittleEndian.AppendUint64(out, seq)
	out = binary.AppendUvarint(out, uint64(len(b.ops)))
	for _, o := range b.ops {
		out = append(out, o.kind)
		out = appendBytes(out, o.key)
		if o.kind == kindPut {
			out = appendBytes(out, o.val)
		}
	}
	return out
}

func decodeBatch(p []byte) (seq uint64, b *Batch, err error) {
	d := decoder{p: p}
	seq = d.u64()
	n := d.uvarint()
	b = &Batch{}
	for i := uint64(0); i < n && d.err == nil; i++ {
		o := op{kind: d.byte()}
		o.key = d.bytes()
		if o.kind == kindPut {
			o.val = d.bytes()
		} else if o.kind != kindDelete {
			d.fail()
		}
		b.ops = append(b.ops, o)
	}
	if d.err == nil && len(d.p) != 0 {
		d.fail()
	}
	return seq, b, d.err
}

func appendBytes(dst, b []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(b)))
	return append(dst, b...)
}

// decoder reads primitive values and remembers the first failure.
type decoder struct {
	p   []byte
	err error
}

func (d *decoder) fail() {
	if d.err == nil {
		d.err = fmt.Errorf("%w: short or malformed record", ErrCorrupt)
	}
	d.p = nil
}

func (d *decoder) take(n uint64) []byte {
	if uint64(len(d.p)) < n {
		d.fail()
		return nil
	}
	b := d.p[:n:n]
	d.p = d.p[n:]
	return b
}

func (d *decoder) byte() byte {
	if b := d.take(1); b != nil {
		return b[0]
	}
	return 0xff
}

func (d *decoder) u64() uint64 {
	if b := d.take(8); b != nil {
		return binary.LittleEndian.Uint64(b)
	}
	return 0
}

func (d *decoder) uvarint() uint64 {
	v, n := binary.Uvarint(d.p)
	if n <= 0 {
		d.fail()
		return 0
	}
	d.p = d.p[n:]
	return v
}

func (d *decoder) bytes() []byte { return d.take(d.uvarint()) }
