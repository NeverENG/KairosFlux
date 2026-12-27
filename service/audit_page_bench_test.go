package service

import (
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

func BenchmarkAuditPage(b *testing.B) {
	kv := setupBenchKV(b)
	ts := NewTemporalStore(kv)
	const count = 100000
	for i := 0; i < count; i++ {
		key := fmt.Sprintf("profile/%06d", i)
		rec := temporal.Version{Payload: []byte(key), WriteNanos: int64(i + 1), Source: "fixture", SchemaVer: 1}
		if err := kv.storage.Put([]byte(temporal.VersionStorageKey(key, 1)), temporal.EncodeVersionRecord(rec)); err != nil {
			b.Fatal(err)
		}
	}
	kv.storage.Flush()
	for _, start := range []int{0, 50000, 99000} {
		b.Run(fmt.Sprintf("start%d", start), func(b *testing.B) {
			var cursor *ListWritesCursor
			if start != 0 {
				cursor = &ListWritesCursor{LogicalKey: fmt.Sprintf("profile/%06d", start-1), Seq: 1}
			}
			samples := make([]time.Duration, b.N)
			b.ResetTimer()
			for i := range samples {
				now := time.Now()
				page, more, err := ts.ListWritesPage("profile/", 0, 0, "", cursor, 32)
				samples[i] = time.Since(now)
				if err != nil || !more || len(page.Entries) != 32 || len(page.BySource) != 1 || page.BySource[0].Count != 32 {
					b.Fatal("page", err)
				}
				for j, e := range page.Entries {
					if e.WriteNanos != int64(start+j+1) || !e.HashOK || string(e.Payload) != e.LogicalKey {
						b.Fatal(e)
					}
				}
			}
			b.StopTimer()
			sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
			for _, p := range []int{50, 95, 99} {
				b.ReportMetric(float64(samples[(p*b.N-1)/100].Nanoseconds())/1000, fmt.Sprintf("p%d-us", p))
			}
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "pages/s")
		})
	}
}
