// Package mvcc stores many versions of each key and applies transactions with
// snapshot isolation. It is the replicated state machine: every node runs the
// same commands in the same order and must reach the same state.
package mvcc

import (
	"bytes"
	"encoding/binary"
	"errors"
)

// Storage layout. The leading 'd' is replica.DataPrefix.
//
//	dv <escaped key> <inverted version>   one version: flag byte, then value
//	ds <session>                          last request of a client session
//	da <last use> <session>               sessions ordered by age
//	dm watermark | cursor | sessions      garbage collection and counters
var (
	keyWatermark = []byte("dm/watermark")
	keyCursor    = []byte("dm/cursor")
	keySessions  = []byte("dm/sessions")
)

var errBadKey = errors.New("mvcc: malformed key")

// versionPrefix escapes key so that no key's versions sort among another's:
// 0x00 becomes 0x00 0xff, and 0x00 0x01 ends the key.
func versionPrefix(key []byte) []byte {
	out := make([]byte, 0, len(key)+12)
	out = append(out, 'd', 'v')
	out = appendEscaped(out, key)
	return append(out, 0, 1)
}

func appendEscaped(out, key []byte) []byte {
	for {
		i := bytes.IndexByte(key, 0)
		if i < 0 {
			return append(out, key...)
		}
		out = append(out, key[:i]...)
		out = append(out, 0, 0xff)
		key = key[i+1:]
	}
}

// lowerBound is the first storage key that can hold any key >= key.
func lowerBound(key []byte) []byte { return appendEscaped([]byte{'d', 'v'}, key) }

// versionKey inverts the version so that the newest one sorts first.
func versionKey(key []byte, version uint64) []byte {
	return binary.BigEndian.AppendUint64(versionPrefix(key), ^version)
}

func splitVersionKey(k []byte) (key []byte, version uint64, err error) {
	if len(k) < 12 {
		return nil, 0, errBadKey
	}
	version = ^binary.BigEndian.Uint64(k[len(k)-8:])
	esc := k[2 : len(k)-10]
	if bytes.IndexByte(esc, 0) < 0 {
		return esc, version, nil
	}
	key = make([]byte, 0, len(esc))
	for i := 0; i < len(esc); i++ {
		key = append(key, esc[i])
		if esc[i] == 0 {
			i++
		}
	}
	return key, version, nil
}

// BloomPrefix lets storage skip tables that hold no version of a key.
func BloomPrefix(k []byte) []byte {
	if len(k) >= 12 && k[0] == 'd' && k[1] == 'v' {
		return k[:len(k)-8]
	}
	return nil
}
