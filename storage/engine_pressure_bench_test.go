package storage

import (
	"bytes"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
)

// Run with -benchtime=1x. The timer covers admission through MemTable
// publication, including background work, but excludes final drain and audit.
func BenchmarkProjectedPressure(b *testing.B) {
	benchmarkProjectedWrites(b, 128<<10)
}

// Keep the same projected data and verification, but defer the only
// flush until after the timer. This separates CPU cost from credit stalls.
func BenchmarkProjectedInMemory(b *testing.B) {
	benchmarkProjectedWrites(b, 32<<20)
}

func benchmarkProjectedWrites(b *testing.B, budget int64) {
	for _, n := range []int{1, 8, 32, 128} {
		b.Run(fmt.Sprintf("writers=%d", n), func(b *testing.B) {
			if b.N != 1 {
				b.Fatal("use -benchtime=1x")
			}
			const count = 65536
			opts := Options{Dir: b.TempDir(), Projection: wordIndex(), MaxInflightBytes: budget, MaxMemTableSize: 100000, MaxCompactionSize: 8}
			db := NewEngine(opts)
			defer db.Close()
			keys := make([][]byte, count)
			for i := range keys {
				keys[i] = fmt.Appendf(nil, "profile/%07d", i)
			}
			value := append([]byte("east "), bytes.Repeat([]byte("x"), 251)...)
			durations := make([]time.Duration, count+count/4)
			var wg sync.WaitGroup
			start := make(chan struct{})
			for j := range n {
				wg.Go(func() {
					<-start
					for i := j; i < count; i += n {
						begin := time.Now()
						err := db.Put(keys[i], value)
						durations[i] = time.Since(begin)
						if err != nil {
							b.Error(err)
							return
						}
						if i%4 == 0 {
							begin = time.Now()
							err = db.Delete(keys[i])
							durations[count+i/4] = time.Since(begin)
							if err != nil {
								b.Error(err)
								return
							}
						}
					}
				})
			}
			ResetCompactionStats()
			b.ResetTimer()
			close(start)
			wg.Wait()
			b.StopTimer()
			if b.Failed() {
				return
			}
			b.ReportMetric(float64(len(durations))/b.Elapsed().Seconds(), "ops/s")
			slices.Sort(durations)
			for _, p := range []int{50, 95, 99} {
				b.ReportMetric(float64(durations[(len(durations)*p-1)/100])/1e3, fmt.Sprintf("p%d-us", p))
			}
			// Eight waiting writers across ~104 flushes can put the stall
			// population on either side of p99. Count slow calls directly.
			b.ReportMetric(float64(durations[(len(durations)*999-1)/1000])/1e3, "p999-us")
			for _, ms := range []int{1, 5, 10} {
				first, _ := slices.BinarySearch(durations, time.Duration(ms)*time.Millisecond)
				b.ReportMetric(float64(len(durations)-first), fmt.Sprintf("ge%dms", ms))
			}
			if budget == 32<<20 && flushTablesWritten.Load() != 0 {
				b.Fatal("unexpected background flush")
			}
			db.Flush()
			if db.InflightBytes() != 0 {
				b.Fatal("credit leak", db.InflightBytes())
			}
			check := func(db *Engine) {
				rows, _, err := db.LookupTerms(b.Context(), opts.Projection.Revision, "east")
				if err != nil || len(rows) != count*3/4 {
					b.Fatal(len(rows), err)
				}
				seen := make(map[string]bool, len(rows))
				for _, r := range rows {
					if !bytes.Equal(r.Value, value) {
						b.Fatal("wrong value", string(r.Key))
					}
					seen[string(r.Key)] = true
				}
				for i, k := range keys {
					if seen[string(k)] != (i%4 != 0) {
						b.Fatal("wrong visibility", string(k))
					}
				}
			}
			check(db)
			if err := db.Close(); err != nil {
				b.Fatal(err)
			}
			s := ReadCompactionStats()
			b.ReportMetric(float64(flushTablesWritten.Load()), "tables")
			if s.FlushBytes == 0 {
				b.Fatal("no flush")
			}
			b.ReportMetric(1+float64(s.CompactionBytes)/float64(s.FlushBytes), "main-WA")
			// A stripe can move between main and sidecar files. Include both
			// layouts before comparing physical write amplification.
			flushed := s.FlushBytes + flushSidecarBytes.Load()
			merged := s.CompactionBytes + compactionSidecarBytes.Load()
			b.ReportMetric(1+float64(merged)/float64(flushed), "indexed-WA")
			b.ReportMetric(float64(flushed+merged)/float64(len(durations)), "indexed-B/write")
			reopened := NewEngine(opts)
			defer reopened.Close()
			check(reopened)
		})
	}
}
