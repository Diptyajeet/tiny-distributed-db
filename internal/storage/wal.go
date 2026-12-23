package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
)

// ErrCorrupt reports data that fails its checksum or cannot be decoded.
var ErrCorrupt = errors.New("storage: corrupt data")

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// A WAL record is crc32c(4) | length(4) | payload. The checksum covers the
// length and the payload, and each payload is one atomic batch.
const walHeader = 8

func appendWALRecord(dst, payload []byte) []byte {
	start := len(dst)
	dst = append(dst, 0, 0, 0, 0)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(payload)))
	dst = append(dst, payload...)
	binary.LittleEndian.PutUint32(dst[start:], crc32.Checksum(dst[start+4:], crcTable))
	return dst
}

// replayWAL calls fn for each intact record. It returns torn=true if it
// stopped at an incomplete or damaged record.
func replayWAL(f File, fn func(payload []byte) error) (torn bool, err error) {
	size, err := f.Size()
	if err != nil {
		return false, err
	}
	data := make([]byte, size)
	if n, err := f.ReadAt(data, 0); int64(n) != size {
		return false, fmt.Errorf("read wal: %w", err)
	} else if err != nil && !errors.Is(err, io.EOF) {
		return false, err
	}
	for len(data) > 0 {
		if len(data) < walHeader {
			return true, nil
		}
		n := uint64(binary.LittleEndian.Uint32(data[4:]))
		if uint64(len(data)-walHeader) < n {
			return true, nil
		}
		rec := data[:walHeader+int(n)]
		if crc32.Checksum(rec[4:], crcTable) != binary.LittleEndian.Uint32(rec) {
			return true, nil
		}
		if err := fn(rec[walHeader:]); err != nil {
			return false, err
		}
		data = data[len(rec):]
	}
	return false, nil
}
