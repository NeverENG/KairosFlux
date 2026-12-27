package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"
)

func TestWALClosedSubmissions(t *testing.T) {
	w, err := NewWAL(filepath.Join(t.TempDir(), "wal.log"))
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 2)
	go func() { results <- w.Append(WALOpPut, []byte("k"), []byte("v")) }()
	go func() { results <- w.Rewrite(nil) }()
	for range 2 {
		select {
		case err := <-results:
			if !errors.Is(err, os.ErrClosed) {
				t.Fatal(err)
			}
		case <-time.After(time.Second):
			t.Fatal("submission blocked after WAL shutdown")
		}
	}
}

func TestWALCloseDuringBurst(t *testing.T) {
	w, err := NewWAL(filepath.Join(t.TempDir(), "wal.log"))
	if err != nil {
		t.Fatal(err)
	}
	const n = walMaxBatch * 3
	start := make(chan struct{})
	acked := make(chan struct{})
	var first sync.Once
	var writers sync.WaitGroup
	outcomes := make([]error, n)
	for i := range n {
		writers.Go(func() {
			<-start
			outcomes[i] = w.Append(WALOpPut, binary.BigEndian.AppendUint64(nil, uint64(i)), []byte("v"))
			if outcomes[i] == nil {
				first.Do(func() { close(acked) })
			}
		})
	}
	close(start)
	select {
	case <-acked:
	case <-time.After(5 * time.Second):
		t.Fatal("no acknowledged writes")
	}
	var closers sync.WaitGroup
	for range 8 {
		closers.Go(func() {
			if err := w.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	done := make(chan struct{})
	go func() { writers.Wait(); closers.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown stranded submissions")
	}
	seen := make([]bool, n)
	rows := replayAll(t, w)
	for _, row := range rows {
		i := binary.BigEndian.Uint64(row.key)
		if i >= n || seen[i] || row.op != WALOpPut || string(row.value) != "v" {
			t.Fatal(row)
		}
		seen[i] = true
	}
	for i, err := range outcomes {
		if (err == nil) != seen[i] || (err != nil && !errors.Is(err, os.ErrClosed)) {
			t.Fatalf("write %d err=%v persisted=%v", i, err, seen[i])
		}
	}
	t.Logf("persisted=%d rejected=%d", len(rows), n-len(rows))
}

// Fixed-count closed-loop writers. Validate every acknowledged key after close.
func BenchmarkWALDurableAppend(b *testing.B) {
	for _, clients := range []int{1, 8, 32, 128} {
		b.Run(fmt.Sprintf("clients=%d", clients), func(b *testing.B) {
			w, err := NewWAL(filepath.Join(b.TempDir(), "wal.log"))
			if err != nil {
				b.Fatal(err)
			}
			value := bytes.Repeat([]byte("x"), 256)
			delays := make([]time.Duration, b.N)
			var wg sync.WaitGroup
			start := make(chan struct{})
			for j := range min(clients, b.N) {
				wg.Go(func() {
					<-start
					var key [8]byte
					for i := j; i < b.N; i += clients {
						binary.BigEndian.PutUint64(key[:], uint64(i))
						begin := time.Now()
						err := w.Append(WALOpPut, key[:], value)
						delays[i] = time.Since(begin)
						if err != nil {
							b.Error(err)
							return
						}
					}
				})
			}
			b.ReportAllocs()
			b.ResetTimer()
			close(start)
			wg.Wait()
			b.StopTimer()
			if err := w.Close(); err != nil {
				b.Fatal(err)
			}
			seen := make([]bool, b.N)
			count := 0
			err = w.Replay(func(op uint8, key, v []byte) error {
				if len(key) != 8 || op != WALOpPut || !bytes.Equal(v, value) {
					return fmt.Errorf("incorrect record")
				}
				i := binary.BigEndian.Uint64(key)
				if i >= uint64(b.N) || seen[i] {
					return fmt.Errorf("unexpected key %d", i)
				}
				seen[i] = true
				count++
				return nil
			})
			if err != nil || count != b.N {
				b.Fatal(err, count)
			}
			slices.Sort(delays)
			for _, p := range []int{50, 95, 99} {
				b.ReportMetric(float64(delays[(len(delays)*p+99)/100-1])/1e6, fmt.Sprintf("p%d-ms", p))
			}
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "append/s")
		})
	}
}
