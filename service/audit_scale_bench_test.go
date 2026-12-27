package service

import (
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/internal/benchdata"
	"github.com/ChronoBrew/KairosFlux/storage"
)

// Ten million published profiles across many immutable tables. Measure the
// same page positions independently of table generation and engine startup.
func BenchmarkAuditTenMillion(b *testing.B) {
	const rows = 10_000_000
	opts := storage.Options{Dir: b.TempDir()}
	tables, err := benchdata.Profiles(opts, rows)
	if err != nil {
		b.Fatal(err)
	}
	b.Logf("%d profiles, %d tables", rows, len(tables))
	db := storage.NewEngine(opts)
	defer db.Close()
	ts := NewTemporalStore(&KVServer{storage: db})
	for _, start := range []int{0, 5_000_000, 9_999_968} {
		b.Run(fmt.Sprintf("start%d", start), func(b *testing.B) {
			var after *ListWritesCursor
			if start > 0 {
				after = &ListWritesCursor{LogicalKey: fmt.Sprintf("profile/%07d", start-1), Seq: 1}
			}
			var wantKeys, wantPayloads [32]string
			for i := range wantKeys {
				wantKeys[i] = fmt.Sprintf("profile/%07d", start+i)
				wantPayloads[i] = fmt.Sprintf(`{"owner":"M%d","region":"east"}`, start+i)
			}
			latencies := make([]time.Duration, b.N)
			b.ResetTimer()
			for i := range latencies {
				now := time.Now()
				page, more, err := ts.ListWritesPage("profile/", 0, 0, "", after, 32)
				latencies[i] = time.Since(now)
				if err != nil || len(page.Entries) != 32 || more != (start+32 < rows) {
					b.Fatal(start, len(page.Entries), more, err)
				}
				for j, e := range page.Entries {
					if !e.HashOK || e.Seq != 1 || e.LogicalKey != wantKeys[j] || string(e.Payload) != wantPayloads[j] {
						b.Fatal(start, j, e)
					}
				}
			}
			b.StopTimer()
			sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
			for _, p := range []int{50, 95, 99} {
				b.ReportMetric(float64(latencies[(p*b.N-1)/100].Nanoseconds())/1000, fmt.Sprintf("p%d-us", p))
			}
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "pages/s")
		})
	}
}
