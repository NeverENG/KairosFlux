package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestLargeBlockPointReads(t *testing.T) {
	var data bytes.Buffer
	enc := newTableEncoder(&data, 4)
	keys := []string{"a", "b", "c", "d"}
	vals := [][]byte{bytes.Repeat([]byte{7}, 40<<10), nil, {}, []byte("last")}
	for i, key := range keys {
		if err := enc.row([]byte(key), vals[i]); err != nil {
			t.Fatal(err)
		}
	}
	if err := enc.out.Flush(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "large.sst")
	if err := os.WriteFile(path, data.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	ss := NewSSTable(Options{BlockCacheBytes: 2 << 20})
	defer ss.closeFiles()
	bi := &blockIndex{entries: []BlockIndexEntry{{LastKey: []byte("d")}}, dataEnd: int64(data.Len())}
	read := func(key string) ([]byte, bool, error) { return ss.searchBlock(path, []byte(key), bi) }
	for range 3 {
		for i, key := range keys {
			v, ok, err := read(key)
			if err != nil || !ok || !bytes.Equal(v, vals[i]) || (v == nil) != (vals[i] == nil) {
				t.Fatal(key, len(v), ok, err)
			}
			if len(v) > 0 {
				v[0]++
			}
		}
		if _, ok, err := read("bb"); ok || err != nil {
			t.Fatal(ok, err)
		}
	}
	// Simulate a fingerprint collision and a stale routing hint separately.
	idx := pointOffsets(data.Bytes())
	copy(idx[8:12], idx[:4])
	if _, end := pointRange(idx, []byte("a")); end != 0 {
		t.Fatal("ambiguous route")
	}
	binary.LittleEndian.PutUint32(idx, 0)
	ss.blocks.dropFile(path)
	ss.blocks.store(blockCacheKey{path: path, kind: pointIndex}, idx)
	if v, ok, err := read("a"); !ok || err != nil || !bytes.Equal(v, vals[0]) {
		t.Fatal(ok, err)
	}
	ss.blocks.dropFile(path)
	if _, ok, _ := read("a"); !ok {
		t.Fatal("missing initial row")
	}
	if err := os.Truncate(path, int64(data.Len()-1)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := read("d"); !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	if pointOffsets(data.Bytes()[:data.Len()-1]) != nil {
		t.Fatal("indexed a truncated row")
	}
}
