package storage

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

// A second crash must not lose acknowledged writes behind an earlier tear.
func TestWALAppendAfterTornRestart(t *testing.T) {
	prefix := encodeRecord(WALOpPut, []byte("before"), []byte("old"))
	tail := encodeRecord(WALOpPut, []byte("partial"), []byte("not committed"))
	after := encodeRecord(WALOpPut, []byte("after"), []byte("new"))
	for cut := 1; cut < len(tail); cut++ {
		t.Run(fmt.Sprint(cut), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "wal.log")
			if err := os.WriteFile(path, bytes.Join([][]byte{prefix, tail[:cut]}, nil), filePerm); err != nil {
				t.Fatal(err)
			}
			w, err := NewWAL(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := w.Append(WALOpPut, []byte("after"), []byte("new")); err != nil {
				w.Close()
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(got, bytes.Join([][]byte{prefix, after}, nil)) {
				t.Fatal("new write follows a partial record", err)
			}
			reopened, err := NewWAL(path)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			rows := replayAll(t, reopened)
			if len(rows) != 2 || string(rows[0].key) != "before" || string(rows[1].key) != "after" || string(rows[1].value) != "new" {
				t.Fatal(rows)
			}
		})
	}
}

func BenchmarkWALRecovery(b *testing.B) {
	const n = 65536
	path := filepath.Join(b.TempDir(), "wal.log")
	var buf bytes.Buffer
	value := bytes.Repeat([]byte("x"), 256)
	for i := range n {
		key := binary.BigEndian.AppendUint64(nil, uint64(i))
		buf.Write(encodeRecord(WALOpPut, key, value))
	}
	if err := os.WriteFile(path, buf.Bytes(), filePerm); err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(buf.Len()))
	delays := make([]time.Duration, b.N)
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		start := time.Now()
		count := 0
		check := func(op uint8, key, data []byte) error {
			if op != WALOpPut || len(key) != 8 || binary.BigEndian.Uint64(key) != uint64(count) || !bytes.Equal(data, value) {
				return fmt.Errorf("incorrect record %d", count)
			}
			count++
			return nil
		}
		w, err := RecoverWAL(path, check)
		if err != nil {
			b.Fatal(err)
		}
		if closeErr := w.Close(); err != nil || closeErr != nil || count != n {
			b.Fatal(err, closeErr, count)
		}
		delays[i] = time.Since(start)
	}
	b.StopTimer()
	slices.Sort(delays)
	for _, p := range []int{50, 95, 99} {
		b.ReportMetric(float64(delays[(len(delays)*p+99)/100-1])/1e6, fmt.Sprintf("p%d-ms", p))
	}
}

func TestWALRecoveryErrorsPreserveFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	prefix := encodeRecord(WALOpPut, []byte("k"), []byte{})
	raw := append(prefix, WALOpPut, 0, 0)
	if err := os.WriteFile(path, raw, filePerm); err != nil {
		t.Fatal(err)
	}
	fail := fmt.Errorf("apply rejected")
	w, err := RecoverWAL(path, func(op uint8, key, value []byte) error {
		if value == nil {
			t.Fatal("empty put decoded as tombstone")
		}
		return fail
	})
	if w != nil || err != fail {
		t.Fatal(w, err)
	}
	check := func() {
		t.Helper()
		data, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(data, raw) {
			t.Fatal("failed recovery modified log", err)
		}
	}
	check()
	raw[len(prefix)] = 99
	if err := os.WriteFile(path, raw, filePerm); err != nil {
		t.Fatal(err)
	}
	if w, err := NewWAL(path); w != nil || err == nil {
		t.Fatal("accepted unknown opcode")
	}
	check()
}

func TestWALRecoveryChecksLengthBeforeAllocation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	raw := []byte{WALOpPut, 255, 255, 255, 255, 255, 255, 255, 255}
	if err := os.WriteFile(path, raw, filePerm); err != nil {
		t.Fatal(err)
	}
	w, err := RecoverWAL(path, func(uint8, []byte, []byte) error {
		return fmt.Errorf("unexpected record")
	})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if w.Append(99, nil, nil) == nil || w.Rewrite([]WALRecord{{Op: 99}}) == nil {
		t.Fatal("accepted invalid operation")
	}
	if info, err := os.Stat(path); err != nil || info.Size() != 0 {
		t.Fatal(info, err)
	}
}

// Independent reference encoder for the original on-disk format.
func encodeRecord(op uint8, key, value []byte) []byte {
	buf := make([]byte, 9, 9+len(key)+len(value))
	buf[0] = op
	binary.BigEndian.PutUint32(buf[1:5], uint32(len(key)))
	binary.BigEndian.PutUint32(buf[5:9], uint32(len(value)))
	buf = append(buf, key...)
	buf = append(buf, value...)
	return buf
}
