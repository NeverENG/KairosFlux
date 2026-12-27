package semantic

import (
	"fmt"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/internal/benchdata"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/storage"
)

// Replay the independent A2A selectors and the historical single-owner
// control. Verify each with a full scan oracle before comparing read costs.
// Run with -benchtime=1x. Timings exclude construction and the oracle.
func BenchmarkProfileSelectivityTenMillion(b *testing.B) {
	if b.N != 1 {
		b.Fatal("use -benchtime=1x")
	}
	const count = 10_000_000
	idx, err := KV().Index("profiles")
	if err != nil {
		b.Fatal(err)
	}
	opts := storage.Options{Dir: b.TempDir(), Projection: idx.Projection()}
	if _, err := benchdata.Profiles(opts, count); err != nil {
		b.Fatal(err)
	}
	db := storage.NewEngine(opts)
	defer db.Close()
	ids := []int{500001}
	want := map[string]string{}
	for i := range 41 {
		ids = append(ids, (10001+i*210073)%count)
	}
	for _, id := range ids {
		k := temporal.VersionStorageKey(fmt.Sprintf("profile/%07d", id), 1)
		want[fmt.Sprintf(`{"owner":"M%d","region":"east"}`, id)] = k
	}
	seen := map[string]bool{}
	versions := 0
	err = db.ScanRangeChecked(nil, nil, func(k, v []byte) bool {
		_, _, ok := temporal.ParseVersionStorageKey(string(k))
		if !ok {
			return true
		}
		versions++
		r, ok := temporal.DecodeCheckedVersion(v)
		if !ok {
			b.Fatal("invalid record", string(k))
		}
		if expected, ok := want[string(r.Payload)]; ok {
			if string(k) != expected || seen[expected] {
				b.Fatal("ambiguous owner", string(k))
			}
			seen[expected] = true
		}
		return true
	})
	if err != nil || versions != count || len(seen) != len(ids) {
		b.Fatal(err, versions, len(seen))
	}
	b.ResetTimer()
	var verified, blocks, anchors, indexBytes, peak int
	for _, id := range ids {
		owner := fmt.Sprintf("M%d", id)
		terms, err := (Filter{Equal: map[string]string{"value/owner": owner, "value/region": "east"}}).terms()
		if err != nil {
			b.Fatal(err)
		}
		start := time.Now()
		rows, s, err := db.LookupTerms(b.Context(), opts.Projection.Revision, terms...)
		duration := time.Since(start)
		expected := want[fmt.Sprintf(`{"owner":"%s","region":"east"}`, owner)]
		if err != nil || len(rows) != 1 || string(rows[0].Key) != expected || s.FallbackBlocks != 0 {
			b.Fatal(owner, len(rows), s, err)
		}
		verified += s.RowsChecked
		blocks += s.BlocksRead
		anchors += s.AnchorBlocks
		indexBytes += s.IndexBytes
		peak = max(peak, s.RowsChecked)
		b.Logf("owner=%s verified=%d blocks=%d anchors=%d index=%d elapsed=%v", owner, s.RowsChecked, s.BlocksRead, s.AnchorBlocks, s.IndexBytes, duration)
	}
	b.StopTimer()
	b.ReportMetric(float64(verified), "verified/batch")
	b.ReportMetric(float64(peak), "max-verified")
	b.ReportMetric(float64(blocks), "blocks/batch")
	b.ReportMetric(float64(anchors), "anchors/batch")
	b.ReportMetric(float64(indexBytes), "index-B/batch")
}
