package storage

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"io"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

// Checkpoint the same hot set repeatedly, including rename and both syncs.
// Read the final file back and compare every record outside the timer.
func BenchmarkWALRewrite8K(b *testing.B) {
	w, err := NewWAL(filepath.Join(b.TempDir(), "wal.log"))
	if err != nil {
		b.Fatal(err)
	}
	defer w.Close()
	records := make([]WALRecord, 8192)
	value := bytes.Repeat([]byte("x"), 256)
	for i := range records {
		records[i] = WALRecord{Op: WALOpPut, Key: binary.BigEndian.AppendUint64(nil, uint64(i)), Value: value}
	}
	delays := make([]time.Duration, b.N)
	b.ReportAllocs()
	b.SetBytes(int64(len(records) * (9 + 8 + len(value))))
	b.ResetTimer()
	for i := range b.N {
		start := time.Now()
		if err := w.Rewrite(records); err != nil {
			b.Fatal(err)
		}
		delays[i] = time.Since(start)
	}
	b.StopTimer()
	slices.Sort(delays)
	for _, p := range []struct {
		rank int
		name string
	}{{50, "p50-ms"}, {95, "p95-ms"}, {99, "p99-ms"}} {
		b.ReportMetric(float64(delays[(len(delays)*p.rank+99)/100-1])/1e6, p.name)
	}
	count := 0
	err = w.Replay(func(op uint8, key, data []byte) error {
		if op != WALOpPut || len(key) != 8 || binary.BigEndian.Uint64(key) != uint64(count) || !bytes.Equal(data, value) {
			b.Fatalf("unexpected record %d", count)
		}
		count++
		return nil
	})
	if err != nil || count != len(records) {
		b.Fatal(err, count)
	}
}

type recordSink struct {
	data   bytes.Buffer
	writes int
	short  bool
}

func (s *recordSink) Write(data []byte) (int, error) {
	s.writes++
	if s.short {
		return s.data.Write(data[:len(data)-1])
	}
	return s.data.Write(data)
}

func TestWALBufferedRecords(t *testing.T) {
	sink := new(recordSink)
	writer := bufio.NewWriterSize(sink, walBufferSize)
	var expected bytes.Buffer
	add := func(op uint8, key, value []byte) {
		t.Helper()
		expected.Write(encodeRecord(op, key, value))
		if err := bufferRecord(writer, op, key, value); err != nil {
			t.Fatal(err)
		}
	}
	value := bytes.Repeat([]byte("x"), 256)
	for i := range 8192 {
		add(WALOpPut, binary.BigEndian.AppendUint64(nil, uint64(i)), value)
	}
	if err := writer.Flush(); err != nil {
		t.Fatal(err)
	}
	// Each write fits exactly 240 whole 273-byte records except the last.
	if sink.writes != 35 {
		t.Fatal(sink.writes)
	}
	add(WALOpDelete, []byte("k"), nil)
	add(WALOpPut, []byte("full"), make([]byte, walBufferSize-13))
	add(WALOpPut, []byte("large"), make([]byte, walBufferSize+1))
	add(WALOpPut, []byte("empty"), []byte{})
	if err := writer.Flush(); err != nil || !bytes.Equal(sink.data.Bytes(), expected.Bytes()) {
		t.Fatal("buffered output differs from original format", err)
	}
}

func TestWALBatchShortWrite(t *testing.T) {
	sink := &recordSink{short: true}
	writer := bufio.NewWriterSize(sink, walBufferSize)
	w := &WAL{}
	batch := []*walReq{
		{op: WALOpPut, key: []byte("a"), value: []byte("1"), done: make(chan error, 1)},
		{op: WALOpDelete, key: []byte("b"), done: make(chan error, 1)},
	}
	for range 2 {
		w.commit(writer, batch)
		for _, r := range batch {
			if err := <-r.done; err != io.ErrShortWrite {
				t.Fatal("acknowledged a torn batch", err)
			}
		}
	}
	if sink.writes != 1 {
		t.Fatal("appended after a torn write", sink.writes)
	}
}
