package storage

import (
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
)

// Model a blocked maintenance worker while eight snapshot streams publish
// four successive revisions. No more writes arrive to wake it after release.
func BenchmarkCompactionBurst(b *testing.B) {
	benchmarkCompactionStreams(b, true, 256)
}

// Use the same input with maintenance and publications freely interleaved.
func BenchmarkCompactionStreams(b *testing.B) {
	benchmarkCompactionStreams(b, false, 256)
}

// Larger tables can outpace a single merge worker without any test lock.
func BenchmarkCompactionMillionWrites(b *testing.B) {
	benchmarkCompactionStreams(b, false, 4096)
}

func benchmarkCompactionStreams(b *testing.B, blocked bool, rows int) {
	if b.N != 1 {
		b.Fatal("use -benchtime=1x")
	}
	b.StopTimer()
	const shards, writers = 64, 8
	keyFormat, limit := "profile/%05d", 3*time.Second
	if shards*rows > 100000 {
		keyFormat, limit = "profile/%06d", 10*time.Second
	}
	opts := Options{Dir: b.TempDir(), MaxCompactionSize: 4, Projection: wordIndex()}
	db := NewEngine(opts)
	defer db.Close()
	ResetCompactionStats()
	if blocked {
		db.fileMu.Lock()
	}
	ingest := time.Now()
	var wg sync.WaitGroup
	for worker := range writers {
		wg.Go(func() {
			for revision := range 4 {
				for s := worker; s < shards; s += writers {
					batch := make([]LogEntry, rows)
					for j := range rows {
						i := s*rows + j
						batch[j].Key = fmt.Appendf(nil, keyFormat, i)
						if revision < 3 || i%4 != 0 {
							batch[j].Value = fmt.Appendf(nil, "live r%d id%d", revision, i)
						}
					}
					if err := db.FlushToSSTable(batch); err != nil {
						b.Error(err)
						return
					}
				}
			}
		})
	}
	wg.Wait()
	start := time.Now()
	if blocked {
		db.fileMu.Unlock()
	}
	b.ReportMetric(float64(start.Sub(ingest).Microseconds())/1000, "publish-ms")
	if b.Failed() {
		return
	}
	for len(db.sst.Metas()) > 1 && time.Since(start) < limit {
		time.Sleep(time.Millisecond)
	}
	b.ReportMetric(float64(time.Since(start).Microseconds())/1000, "wait-ms")
	b.ReportMetric(float64(len(db.sst.Metas())), "tables")
	written := ReadCompactionStats()
	b.ReportMetric(1+float64(written.CompactionBytes+compactionSidecarBytes.Load())/float64(written.FlushBytes+flushSidecarBytes.Load()), "table-WA")
	check := func(db *Engine) {
		b.Helper()
		got, _, err := db.LookupTerms(b.Context(), opts.Projection.Revision, "live")
		if err != nil || len(got) != shards*rows*3/4 {
			b.Fatal(len(got), err)
		}
		for j, r := range got {
			i := j + j/3 + 1
			if string(r.Key) != fmt.Sprintf(keyFormat, i) || string(r.Value) != fmt.Sprintf("live r3 id%d", i) {
				b.Fatal(j, r)
			}
		}
	}
	check(db)
	if err := db.Close(); err != nil {
		b.Fatal(err)
	}
	begin := time.Now()
	reopened := NewEngine(opts)
	defer reopened.Close()
	b.ReportMetric(float64(time.Since(begin).Microseconds()), "reopen-us")
	check(reopened)
	var samples [128]time.Duration
	var indexBytes int64
	b.StartTimer()
	for j := range samples {
		i := j * 127 % (shards * rows)
		term := fmt.Sprintf("id%d", i)
		start := time.Now()
		got, stats, err := reopened.LookupTerms(b.Context(), opts.Projection.Revision, term)
		samples[j] = time.Since(start)
		if err != nil || i%4 == 0 && len(got) != 0 || i%4 != 0 && (len(got) != 1 || string(got[0].Value) != "live r3 "+term) {
			b.Fatal(i, got, err)
		}
		indexBytes += int64(stats.IndexBytes)
	}
	b.StopTimer()
	slices.Sort(samples[:])
	for _, p := range []int{50, 95, 99} {
		b.ReportMetric(float64(samples[(len(samples)*p-1)/100])/1000, fmt.Sprintf("p%d-us", p))
	}
	b.ReportMetric(float64(indexBytes)/float64(len(samples)), "index-B/query")
	b.ReportMetric(float64(len(samples))/b.Elapsed().Seconds(), "queries/s")
}

// All notifications coalesce while maintenance is blocked. Closing the
// input stream must not strand eligible runs until the next external write.
func TestCompactionBurstDrains(t *testing.T) {
	db := NewEngine(Options{Dir: t.TempDir(), MaxCompactionSize: 4, Projection: wordIndex()})
	defer db.Close()
	func() {
		db.fileMu.Lock()
		defer db.fileMu.Unlock()
		for i := range 16 {
			if err := db.FlushToSSTable([]LogEntry{entry("k", fmt.Sprint(i))}); err != nil {
				t.Fatal(err)
			}
		}
	}()
	deadline := time.Now().Add(5 * time.Second)
	for len(db.sst.Metas()) != 1 {
		if time.Now().After(deadline) {
			t.Fatalf("stranded %d tables", len(db.sst.Metas()))
		}
		time.Sleep(time.Millisecond)
	}
	if got, err := db.Get([]byte("k")); err != nil || string(got) != "15" {
		t.Fatal(got, err)
	}
}

func TestCompactionBurstStopped(t *testing.T) {
	opts := Options{Dir: t.TempDir(), MaxCompactionSize: 2}
	db := newBareMemTable(NewSSTable(opts), opts)
	defer db.sst.closeFiles()
	db.stopCh = make(chan struct{})
	db.compactCh = make(chan struct{}, 1)
	for i := range 4 {
		if err := db.FlushToSSTable([]LogEntry{entry("k", fmt.Sprint(i))}); err != nil {
			t.Fatal(err)
		}
	}
	if db.compactPending.Load() != 4 || len(db.compactCh) != 1 {
		t.Fatal("lost publication or duplicate wakeup")
	}
	close(db.stopCh)
	db.ListenCompactCh()
	if len(db.sst.Metas()) != 4 {
		t.Fatal("processed queued work on shutdown")
	}
}
