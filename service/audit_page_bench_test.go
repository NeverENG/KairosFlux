package service

import (
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

func auditFixture(b *testing.B, count int) *TemporalStore {
	kv := setupBenchKV(b)
	ts := NewTemporalStore(kv)
	for i := 0; i < count; i++ {
		key := fmt.Sprintf("profile/%06d", i)
		rec := temporal.Version{Payload: []byte(key), WriteNanos: int64(i + 1), Source: "fixture", SchemaVer: 1}
		if err := kv.storage.Put([]byte(temporal.VersionStorageKey(key, 1)), temporal.EncodeVersionRecord(rec)); err != nil {
			b.Fatal(err)
		}
	}
	kv.storage.Flush()
	return ts
}

func BenchmarkAuditPage(b *testing.B) {
	ts := auditFixture(b, 100000)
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

// One iteration walks every cursor in order. Verify each revision and measure
// individual page latency separately from whole-export time.
func BenchmarkAuditExport(b *testing.B) {
	const rows, size = 100_000, 32
	ts := auditFixture(b, rows)
	samples := make([]time.Duration, 0, b.N*(rows/size))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var cursor *ListWritesCursor
		total := 0
		for {
			start := time.Now()
			page, more, err := ts.ListWritesPage("profile/", 0, 0, "", cursor, size)
			samples = append(samples, time.Since(start))
			if err != nil || len(page.Entries) != size || len(page.BySource) != 1 || page.BySource[0].Count != size {
				b.Fatal(total, err)
			}
			for _, entry := range page.Entries {
				if entry.WriteNanos != int64(total+1) || entry.Seq != 1 || !entry.HashOK || entry.LogicalKey != fmt.Sprintf("profile/%06d", total) || string(entry.Payload) != entry.LogicalKey {
					b.Fatal(total, entry)
				}
				total++
			}
			if !more {
				break
			}
			last := page.Entries[len(page.Entries)-1]
			cursor = &ListWritesCursor{LogicalKey: last.LogicalKey, Seq: last.Seq}
		}
		if total != rows {
			b.Fatal(total)
		}
	}
	b.StopTimer()
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	for _, p := range []int{50, 95, 99} {
		b.ReportMetric(float64(samples[(p*len(samples)-1)/100].Nanoseconds())/1000, fmt.Sprintf("p%d-us", p))
	}
	b.ReportMetric(float64(len(samples))/b.Elapsed().Seconds(), "pages/s")
}
