package mvcc

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// Command kinds.
const (
	cmdTxn     = 1
	cmdSession = 2
	cmdGC      = 3
	cmdProbe   = 4
)

// Write is one buffered change.
type Write struct {
	Key, Value []byte
	Delete     bool
}

// Span is the key range [Start, End). An empty End means only the key Start.
type Span struct{ Start, End []byte }

// Txn is a transaction's commit request. It carries everything needed to
// decide the outcome, so every node reaches the same decision.
type Txn struct {
	Snapshot uint64
	// Session and Seq identify the request, so that a retry is answered from
	// the stored Reply instead of being applied again. Session 0 opts out.
	Session, Seq uint64
	Reply        []byte
	Writes       []Write
	// Checks must not have changed since Snapshot. Writes are always checked.
	Checks []Span
	// Drops are ranges to delete in full. The keys are found while applying,
	// so dropping a large table does not need a large command. Each range
	// should also be in Checks.
	Drops []Span
}

func appendBytes(b, v []byte) []byte {
	return append(binary.AppendUvarint(b, uint64(len(v))), v...)
}

func (t *Txn) Encode() []byte {
	b := []byte{cmdTxn}
	for _, v := range []uint64{t.Snapshot, t.Session, t.Seq} {
		b = binary.AppendUvarint(b, v)
	}
	b = appendBytes(b, t.Reply)
	b = binary.AppendUvarint(b, uint64(len(t.Writes)))
	for _, w := range t.Writes {
		b = appendBytes(b, w.Key)
		if w.Delete {
			b = append(b, 0)
		} else {
			b = appendBytes(append(b, 1), w.Value)
		}
	}
	for _, spans := range [][]Span{t.Checks, t.Drops} {
		b = binary.AppendUvarint(b, uint64(len(spans)))
		for _, s := range spans {
			b = appendBytes(appendBytes(b, s.Start), s.End)
		}
	}
	return b
}

// EncodeNewSession registers a client. Its ID is the version that applies it.
func EncodeNewSession() []byte { return []byte{cmdSession} }

// EncodeGC raises the watermark and examines up to limit stored versions.
func EncodeGC(watermark, limit uint64) []byte {
	return binary.AppendUvarint(binary.AppendUvarint([]byte{cmdGC}, watermark), limit)
}

// EncodeProbe asks whether a session's request was applied. Going through the
// log orders the question after any earlier proposal of that request.
func EncodeProbe(session, seq uint64) []byte {
	return binary.AppendUvarint(binary.AppendUvarint([]byte{cmdProbe}, session), seq)
}

var errMalformed = errors.New("mvcc: malformed command")

type decoder struct {
	b   []byte
	bad bool
}

func (d *decoder) uvarint() uint64 {
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.bad, d.b = true, nil
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *decoder) bytes() []byte {
	n := d.uvarint()
	if uint64(len(d.b)) < n {
		d.bad, d.b = true, nil
		return nil
	}
	v := d.b[:n:n]
	d.b = d.b[n:]
	return v
}

func decodeTxn(b []byte) (*Txn, error) {
	d := decoder{b: b}
	t := &Txn{Snapshot: d.uvarint(), Session: d.uvarint(), Seq: d.uvarint(), Reply: d.bytes()}
	for n := d.uvarint(); n > 0 && !d.bad; n-- {
		w := Write{Key: d.bytes()}
		switch d.uvarint() {
		case 0:
			w.Delete = true
		case 1:
			w.Value = d.bytes()
		default:
			d.bad = true
		}
		t.Writes = append(t.Writes, w)
	}
	for _, spans := range []*[]Span{&t.Checks, &t.Drops} {
		for n := d.uvarint(); n > 0 && !d.bad; n-- {
			*spans = append(*spans, Span{d.bytes(), d.bytes()})
		}
	}
	if d.bad || len(d.b) > 0 {
		return nil, errMalformed
	}
	return t, nil
}

// Status is the replicated outcome of a command.
type Status uint8

const (
	OK Status = iota
	Conflict
	TooOld
	StaleRequest
	NoSession
	NotApplied
	Malformed
)

// Retryable errors mean the transaction had no effect and may be run again.
var (
	ErrConflict     = errors.New("write conflict: another transaction changed the same data first; retry the transaction")
	ErrTooOld       = errors.New("snapshot too old: its versions have been garbage collected; retry the transaction")
	ErrStaleRequest = errors.New("request sequence number is older than the session's last request")
	ErrNoSession    = errors.New("unknown or expired client session")
	ErrNotApplied   = errors.New("request was not applied")
)

// Result is what applying a command returns, identically on every node.
type Result struct {
	Status  Status
	Version uint64 // commit version, or the new session's ID
	Reply   string // the stored reply when a retry is recognised
	Replay  bool
	More    bool // GC: versions remain to be examined
	GC      bool
	Removed int
}

func (r Result) Err() error {
	switch r.Status {
	case OK:
		return nil
	case Conflict:
		return ErrConflict
	case TooOld:
		return ErrTooOld
	case StaleRequest:
		return ErrStaleRequest
	case NoSession:
		return ErrNoSession
	case NotApplied:
		return ErrNotApplied
	}
	return fmt.Errorf("%w (status %d)", errMalformed, r.Status)
}

// Describe names an encoded command for people. Empty data is Raft's own
// entry, which a leader appends when elected.
func Describe(data []byte) string {
	if len(data) == 0 {
		return "election"
	}
	switch data[0] {
	case cmdTxn:
		return "write"
	case cmdSession:
		return "session"
	case cmdGC:
		return "cleanup"
	case cmdProbe:
		return "probe"
	}
	return "unknown"
}
