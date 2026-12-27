package semantic

import (
	"context"
	"fmt"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/internal/benchdata"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/storage"
)

// One fixture per process. Separate semantic-only startup from the cost of
// the first actual point read in every table. Run with -benchtime=1x.
func BenchmarkReopenTenMillion(b *testing.B) {
	index, err := KV().Index("profiles")
	if err != nil {
		b.Fatal(err)
	}
	opts := storage.Options{Dir: b.TempDir(), Projection: index.Projection()}
	tables, err := benchdata.Profiles(opts, 10_000_000)
	if err != nil {
		b.Fatal(err)
	}
	terms, err := (Filter{Equal: map[string]string{"value/owner": "M500001", "value/region": "east"}}).terms()
	if err != nil {
		b.Fatal(err)
	}
	want := temporal.VersionStorageKey("profile/0500001", 1)
	runtime.GC()
	var open, first, repeat time.Duration
	var openBytes, firstBytes, openTasks uint64
	var cold, hot []time.Duration
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var before, ready, selected runtime.MemStats
		runtime.ReadMemStats(&before)
		start := time.Now()
		db := storage.NewEngine(opts)
		open += time.Since(start)
		openTasks += uint64(runtime.NumGoroutine())
		runtime.ReadMemStats(&ready)
		openBytes += ready.TotalAlloc - before.TotalAlloc
		for j := 0; j < 12; j++ {
			start = time.Now()
			rows, stats, err := db.LookupTerms(context.Background(), opts.Projection.Revision, terms...)
			elapsed := time.Since(start)
			if err != nil || len(rows) != 1 || string(rows[0].Key) != want || stats.RowsChecked != 387 {
				b.Fatal(len(rows), stats, err)
			}
			if j == 0 {
				first += elapsed
				runtime.ReadMemStats(&selected)
				firstBytes += selected.TotalAlloc - ready.TotalAlloc
			} else {
				repeat += elapsed
			}
		}
		for _, samples := range []*[]time.Duration{&cold, &hot} {
			for i, table := range tables {
				start = time.Now()
				raw, err := db.Get(table.MinKey)
				*samples = append(*samples, time.Since(start))
				key := fmt.Sprintf("profile/%07d", i*16384)
				head, ok := temporal.DecodeCurrentValue(raw)
				body := []byte(fmt.Sprintf(`{"owner":"M%d","region":"east"}`, i*16384))
				if err != nil || !ok || head.Seq != 1 || string(table.MinKey) != temporal.CurrentStorageKey(key) || head.PayloadHash != temporal.HashPayload(body) {
					b.Fatal(i, err, ok)
				}
			}
		}
		if err := db.Close(); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	n := float64(b.N)
	b.ReportMetric(open.Seconds()*1000/n, "open-ms")
	b.ReportMetric(first.Seconds()*1000/n, "select-first-ms")
	b.ReportMetric(repeat.Seconds()*1000/(11*n), "select-repeat-ms")
	b.ReportMetric(float64(openBytes)/n, "open-B")
	b.ReportMetric(float64(firstBytes)/n, "select-first-B")
	b.ReportMetric(float64(openTasks)/n, "ready-goroutines")
	for name, samples := range map[string][]time.Duration{"first": cold, "repeat": hot} {
		slices.Sort(samples)
		for _, p := range []int{50, 95, 99} {
			b.ReportMetric(float64(samples[(len(samples)*p-1)/100].Nanoseconds())/1e3, fmt.Sprintf("get-%s-p%d-us", name, p))
		}
	}
}

// BenchmarkProfileMissTenMillion includes SSTable creation and excludes WAL.
// Use one iteration per process to measure the resident cost after visiting
// every filter. Each miss lies between the first and last key in its table.
func BenchmarkProfileMissTenMillion(b *testing.B) {
	if b.N != 1 {
		b.Fatal("run with -benchtime=1x")
	}
	index, err := KV().Index("profiles")
	if err != nil {
		b.Fatal(err)
	}
	opts := storage.Options{Dir: b.TempDir(), Projection: index.Projection()}
	b.ResetTimer()
	start := time.Now()
	tables, err := benchdata.Profiles(opts, 10_000_000)
	elapsed := time.Since(start)
	if err != nil {
		b.Fatal(err)
	}
	var size int64
	for _, m := range tables {
		size += m.Size
	}
	b.ReportMetric(float64(size), "primary-B")
	b.ReportMetric(elapsed.Seconds(), "build-s")
	b.ReportMetric(10_000_000/elapsed.Seconds(), "build-rows/s")
	runtime.GC()
	db := storage.NewEngine(opts)
	defer db.Close()
	for _, phase := range []string{"cold", "warm"} {
		reps := 1
		if phase == "warm" {
			reps = 32
		}
		samples := make([]time.Duration, 0, reps*len(tables))
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for j := range reps {
			for i := range tables {
				id := i*16384 + j*13 + 1
				k := fmt.Sprintf("profile/%07d", id)
				v := []byte(temporal.VersionStorageKey(k, 2))
				start = time.Now()
				_, err := db.Get(v)
				samples = append(samples, time.Since(start))
				if err != storage.ErrKeyNotFound {
					b.Fatalf("%s: %v", k, err)
				}
			}
		}
		runtime.ReadMemStats(&after)
		slices.Sort(samples)
		b.ReportMetric(float64(after.TotalAlloc-before.TotalAlloc)/float64(len(samples)), phase+"-B/miss")
		for _, p := range []int{50, 95, 99} {
			b.ReportMetric(float64(samples[(len(samples)*p-1)/100].Nanoseconds())/1e3, fmt.Sprintf("%s-p%d-us", phase, p))
		}
	}
	for i := range tables {
		id := i*16384 + 1
		raw, err := db.Get([]byte(temporal.CurrentStorageKey(fmt.Sprintf("profile/%07d", id))))
		head, ok := temporal.DecodeCurrentValue(raw)
		if err != nil || !ok || head.Seq != 1 || head.PayloadHash != temporal.HashPayload([]byte(fmt.Sprintf(`{"owner":"M%d","region":"east"}`, id))) {
			b.Fatal(id, err, ok)
		}
	}
	runtime.GC()
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	runtime.KeepAlive(db)
	b.ReportMetric(float64(mem.HeapAlloc), "live-B")
}
