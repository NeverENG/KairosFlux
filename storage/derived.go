package storage

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"os"
	"path/filepath"
	"slices"
)

// Collector receives the sorted, deduplicated output of one merge, including
// tombstones. Returned blobs are optional immutable accelerators. They must
// never be required for correctness or modify the underlying entries.
type Collector interface {
	Observe(key, value []byte) []byte
}

const (
	maxDerivedBytes  = 1 << 20
	derivedEntrySize = 32 + 8 + 4 // digest, offset, length
	derivedMagic     = 0x4b464431 // KFD1
)

type derivedEntry [derivedEntrySize]byte

// The companion file is published before the new meta becomes visible.
// A failed cache write must not abort compaction or publish a partial file.
type derivedWriter struct {
	collector Collector
	file      *os.File
	path      string
	entries   []derivedEntry
	offset    uint64
}

func (w *derivedWriter) abort() {
	if w.file != nil {
		w.file.Close()
		os.Remove(w.file.Name())
		w.file = nil
	}
	w.collector = nil
}

func (w *derivedWriter) observe(k, v []byte) {
	if w.collector == nil {
		return
	}
	b := w.collector.Observe(k, v)
	if len(b) == 0 || len(b) > maxDerivedBytes {
		return
	}
	if w.file == nil {
		f, err := os.CreateTemp(filepath.Dir(w.path), ".derive-*")
		if err != nil {
			w.abort()
			return
		}
		w.file = f
	}
	digest := sha256.Sum256(b)
	var e derivedEntry
	copy(e[:], digest[:])
	binary.BigEndian.PutUint64(e[32:], w.offset)
	binary.BigEndian.PutUint32(e[40:], uint32(len(b)))
	if _, err := w.file.Write(b); err != nil {
		w.abort()
		return
	}
	w.entries = append(w.entries, e)
	w.offset += uint64(len(b))
}

func (w *derivedWriter) publish() {
	if w.file == nil {
		return
	}
	slices.SortFunc(w.entries, func(a, b derivedEntry) int { return bytes.Compare(a[:32], b[:32]) })
	if err := binary.Write(w.file, binary.BigEndian, w.entries); err != nil {
		w.abort()
		return
	}
	footer := [2]uint32{uint32(len(w.entries)), derivedMagic}
	if err := binary.Write(w.file, binary.BigEndian, footer); err != nil {
		w.abort()
		return
	}
	if w.file.Sync() != nil || w.file.Close() != nil || os.Rename(w.file.Name(), w.path) != nil {
		w.abort()
		return
	}
	w.file = nil
}

// Derived is a best-effort content lookup. Readers may race retirement of
// an input SST. A miss always falls back to the durable leaf records.
func (m *Engine) Derived(id [32]byte) ([]byte, bool) {
	for _, meta := range m.sst.Metas() {
		if meta.Level == 0 {
			continue
		}
		b := readDerived(meta.Filepath+".derived", id)
		if b != nil {
			return b, true
		}
	}
	return nil, false
}

func readDerived(path string, id [32]byte) []byte {
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || info.Size() < 8 {
		return nil
	}
	var footer [8]byte
	end := info.Size() - 8
	if _, err := f.ReadAt(footer[:], end); err != nil || binary.BigEndian.Uint32(footer[4:]) != derivedMagic {
		return nil
	}
	hi := int64(binary.BigEndian.Uint32(footer[:]))
	base := end - hi*derivedEntrySize
	if base < 0 {
		return nil
	}
	var entry derivedEntry
	for lo := int64(0); lo < hi; {
		mid := lo + (hi-lo)/2
		if _, err := f.ReadAt(entry[:], base+mid*derivedEntrySize); err != nil {
			return nil
		}
		switch bytes.Compare(entry[:32], id[:]) {
		case -1:
			lo = mid + 1
		case 1:
			hi = mid
		default:
			offset := int64(binary.BigEndian.Uint64(entry[32:]))
			size := int64(binary.BigEndian.Uint32(entry[40:]))
			if offset < 0 || size == 0 || size > maxDerivedBytes || offset > base-size {
				return nil
			}
			b := make([]byte, size)
			if _, err := f.ReadAt(b, offset); err != nil || sha256.Sum256(b) != id {
				return nil
			}
			return b
		}
	}
	return nil
}
