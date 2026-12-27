package storage

import (
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Pause compaction while rebuilding its projection. No completed table has
// changed yet, so independent probes should still see the old, complete view.
func readDuringMerge(t testing.TB, hold time.Duration, size int) ([]time.Duration, time.Duration) {
	t.Helper()
	var pause atomic.Bool
	entered, release := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	p := wordIndex()
	p.Terms = func(_, v []byte, emit func(string)) error {
		if pause.CompareAndSwap(true, false) {
			close(entered)
			<-release
		}
		emit(string(v))
		return nil
	}
	db := NewEngine(Options{Dir: t.TempDir(), Projection: p, MaxCompactionSize: 2})
	defer db.Close()
	for _, key := range []string{"a", "b"} {
		entries := make([]LogEntry, size)
		entries[0] = entry(key, "match")
		for i := 1; i < size; i++ {
			entries[i] = entry(fmt.Sprintf("%s%06d", key, i), "other")
		}
		if err := db.sst.WriteToSSTable(entries); err != nil {
			t.Fatal(err)
		}
	}
	pause.Store(true)
	var elapsed time.Duration
	done := make(chan struct{})
	go func() {
		defer close(done)
		start := time.Now()
		db.CompactSSTable(0)
		elapsed = time.Since(start)
	}()
	defer func() { resume(); <-done }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("merge did not start")
	}
	read := func() {
		rows, _, err := db.LookupTerms(t.Context(), p.Revision, "match")
		if err != nil || len(rows) != 2 || string(rows[0].Key) != "a" || string(rows[1].Key) != "b" {
			t.Errorf("inconsistent rows: %v %v", rows, err)
		}
	}
	var readers sync.WaitGroup
	start := make(chan struct{})
	delays := make([]time.Duration, 32)
	for i := range delays {
		readers.Go(func() {
			<-start
			begin := time.Now()
			read()
			delays[i] = time.Since(begin)
		})
	}
	if hold > 0 {
		timer := time.AfterFunc(hold, resume)
		defer timer.Stop()
	} else {
		resume()
	}
	close(start)
	readers.Wait()
	resume()
	<-done
	read()
	if len(db.sst.Metas()) != 1 {
		t.Fatal("inputs still published")
	}
	return delays, elapsed
}

func TestTermsDuringMerge(t *testing.T) {
	delays, _ := readDuringMerge(t, 3*time.Second, 1)
	if d := slices.Max(delays); d >= 3*time.Second {
		t.Fatalf("probe waited for compaction: %v", d)
	}
}

func BenchmarkTermsDuringMerge(b *testing.B) {
	benchmarkMergeReads(b, 100*time.Millisecond, 1)
}

func BenchmarkTermsDuringMerge64K(b *testing.B) {
	benchmarkMergeReads(b, 0, 32768)
}

func benchmarkMergeReads(b *testing.B, hold time.Duration, size int) {
	var delays []time.Duration
	var total time.Duration
	for range b.N {
		batch, elapsed := readDuringMerge(b, hold, size)
		delays = append(delays, batch...)
		total += elapsed
	}
	b.ReportMetric(float64(total)/float64(b.N)/1e6, "merge-ms")
	slices.Sort(delays)
	for _, p := range []int{50, 95, 99} {
		b.ReportMetric(float64(delays[(len(delays)*p+99)/100-1])/1e3, fmt.Sprintf("p%d-us", p))
	}
}

// Simulate a reader descheduled after pinning but before opening the sidecar.
// Unlinking must leave its data readable and release fds on the final close.
func TestTermPinsOutliveRetiredInputs(t *testing.T) {
	projection := wordIndex()
	db := NewEngine(Options{Dir: t.TempDir(), Projection: projection, MaxCompactionSize: 2})
	defer db.Close()
	for _, value := range []string{"old", "new"} {
		if err := db.Put([]byte("k"), []byte(value)); err != nil {
			t.Fatal(err)
		}
		db.Flush()
	}
	p := probe{project: projection, hits: map[string][]byte{}}
	p.want.add("new")
	tables, _, err := p.pin(t.Context(), db)
	release := sync.OnceFunc(func() {
		for _, table := range tables {
			db.sst.closeRef(table.path)
		}
	})
	defer release()
	if err != nil || len(tables) != 2 {
		t.Fatal(err, len(tables))
	}
	db.CompactSSTable(0)
	for _, table := range tables {
		if err := p.scan(t.Context(), table, projection.Revision); err != nil {
			t.Fatal(err)
		}
	}
	if p.stats.FallbackBlocks != 2 || string(p.hits["k"]) != "new" {
		t.Fatal(p.stats, p.hits)
	}
	release()
	db.sst.fdMu.RLock()
	defer db.sst.fdMu.RUnlock()
	for _, table := range tables {
		if db.sst.fdCache[table.path] != nil {
			t.Errorf("retired handle still cached: %s", table.path)
		}
	}
}
