package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"path/filepath"
	"sync/atomic"
)

const (
	numLevels    = 7
	manifestName = "MANIFEST"
)

// tableMeta describes one live table. It is shared by every version that
// contains the table; the last one to go closes and deletes the file.
type tableMeta struct {
	num, size         uint64
	smallest, largest []byte
	t                 *table
	refs              atomic.Int32
}

// version is an immutable set of tables. Level 0 is ordered oldest to newest
// and may overlap; deeper levels are sorted by key and never overlap.
type version struct {
	levels [numLevels][]*tableMeta
	refs   atomic.Int32
}

type manifest struct {
	nextFile, lastSeq uint64
	logNum            uint64 // WALs below this number are obsolete
	levels            [numLevels][]*tableMeta
}

func (m *manifest) encode() []byte {
	b := make([]byte, 4)
	for _, v := range []uint64{1, m.nextFile, m.lastSeq, m.logNum} { // 1 = format version
		b = binary.AppendUvarint(b, v)
	}
	for _, l := range m.levels {
		b = binary.AppendUvarint(b, uint64(len(l)))
		for _, t := range l {
			b = binary.AppendUvarint(b, t.num)
			b = binary.AppendUvarint(b, t.size)
			b = appendBytes(b, t.smallest)
			b = appendBytes(b, t.largest)
		}
	}
	binary.LittleEndian.PutUint32(b, crc32.Checksum(b[4:], crcTable))
	return b
}

// writeManifest replaces the manifest atomically: write a new file, sync it,
// rename it over the old one, then sync the directory.
func writeManifest(fsys FS, dir string, m *manifest) error {
	tmp := filepath.Join(dir, manifestName+".tmp")
	f, err := fsys.Create(tmp)
	if err != nil {
		return err
	}
	_, err = f.Write(m.encode())
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		// New tables must be durable before a manifest that names them.
		err = fsys.SyncDir(dir)
	}
	if err == nil {
		err = fsys.Rename(tmp, filepath.Join(dir, manifestName))
	}
	if err == nil {
		err = fsys.SyncDir(dir)
	}
	return err
}

// readManifest returns nil, nil if there is no manifest.
func readManifest(fsys FS, dir string) (*manifest, error) {
	f, err := fsys.Open(filepath.Join(dir, manifestName))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	defer f.Close()
	size, err := f.Size()
	if err != nil {
		return nil, err
	}
	b := make([]byte, size)
	if n, err := f.ReadAt(b, 0); int64(n) != size {
		return nil, err
	}
	if len(b) < 4 || crc32.Checksum(b[4:], crcTable) != binary.LittleEndian.Uint32(b) {
		return nil, fmt.Errorf("%w: manifest checksum", ErrCorrupt)
	}
	d := decoder{p: b[4:]}
	if v := d.uvarint(); v != 1 {
		return nil, fmt.Errorf("storage: unsupported manifest version %d", v)
	}
	m := &manifest{nextFile: d.uvarint(), lastSeq: d.uvarint(), logNum: d.uvarint()}
	for l := range m.levels {
		for n := d.uvarint(); n > 0 && d.err == nil; n-- {
			m.levels[l] = append(m.levels[l], &tableMeta{num: d.uvarint(), size: d.uvarint(), smallest: d.bytes(), largest: d.bytes()})
		}
	}
	return m, d.err
}
