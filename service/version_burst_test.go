package service

import (
	"fmt"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/semantic"
)

// Hold writer count, logical keys, payload and version count constant.
// Only the barrier between revisions differs. No HTTP or archive traffic.
func BenchmarkVersionBurst(b *testing.B) {
	idx, err := semantic.KV().Index("profiles")
	if err != nil {
		b.Fatal(err)
	}
	const writers = 64
	for _, mode := range []string{"burst", "continuous"} {
		b.Run(mode, func(b *testing.B) {
			if b.N%writers != 0 && b.N != 1 {
				b.Fatal("use a multiple of 64")
			}
			cfg := closeConfig(b.TempDir())
			cfg.MaxMemTableSize = 1 << 30
			open := func() *KVServer {
				db, err := NewKVServerWithProjection(cfg, idx.Projection())
				if err != nil {
					b.Fatal(err)
				}
				return db
			}
			db := open()
			ts := NewTemporalStore(db)
			keys := make([]string, writers)
			for i := range keys {
				keys[i] = fmt.Sprintf("profile/%07d", i)
			}
			payload := func(j int, seq uint64) string {
				region := "east"
				if seq%2 == 0 {
					region = "west"
				}
				return fmt.Sprintf(`{"owner":"M%d","region":"%s"}`, j, region)
			}
			lat := make([]time.Duration, b.N)
			run := func(lo, hi int) {
				gate := make(chan struct{})
				var wg sync.WaitGroup
				for j := range min(writers, hi-lo) {
					wg.Go(func() {
						<-gate
						for i := lo + j; i < hi; i += writers {
							seq := uint64(i/writers + 1)
							body := []byte(payload(j, seq))
							start := time.Now()
							n, err := ts.PutVersioned(keys[j], body, int64(seq), "burst", 1)
							lat[i] = time.Since(start)
							if err != nil || n != seq {
								b.Error(i, err, n)
								return
							}
						}
					})
				}
				close(gate)
				wg.Wait()
			}
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			b.ReportAllocs()
			b.ResetTimer()
			if mode == "burst" {
				for i := 0; i < b.N; i += writers {
					run(i, min(i+writers, b.N))
				}
			} else {
				run(0, b.N)
			}
			b.StopTimer()
			runtime.ReadMemStats(&after)
			syncs := db.wal.SyncedBatches()
			if err := db.Close(); err != nil {
				b.Fatal(err)
			}
			if syncs == 0 || b.Failed() {
				b.Fatal("no complete run")
			}
			b.ReportMetric(float64(syncs), "syncs")
			b.ReportMetric(float64(b.N)/float64(syncs), "versions/sync")
			b.ReportMetric(float64(after.NumGC-before.NumGC), "GCs")
			b.ReportMetric(float64(after.PauseTotalNs-before.PauseTotalNs)/1e6, "pause-ms")
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "versions/s")
			slices.Sort(lat)
			for _, p := range []int{50, 95, 99} {
				b.ReportMetric(float64(lat[(len(lat)*p-1)/100])/1e6, fmt.Sprintf("p%d-ms", p))
			}
			db = open()
			defer db.Close()
			for i := range b.N {
				seq := uint64(i/writers + 1)
				j := i % writers
				v, ok, err := db.GetVersion(keys[j], seq)
				if err != nil || !ok || string(v.Payload) != payload(j, seq) {
					b.Fatal(i, ok, err)
				}
				if i+writers >= b.N {
					head, ok, err := db.CurrentVersion(keys[j])
					if err != nil || !ok || head.Seq != seq || string(head.Payload) != payload(j, seq) {
						b.Fatal(i, head, ok, err)
					}
				}
			}
		})
	}
}
