package semantic

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/internal/benchdata"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/storage"
)

// One published version per key. Build SSTables outside the timed region.
// This measures selection, not WAL throughput or the cost of snapshot capture.
func BenchmarkSemanticMillion(b *testing.B)    { benchmarkSelection(b, 1_000_000) }
func BenchmarkSemanticTenMillion(b *testing.B) { benchmarkSelection(b, 10_000_000) }

func benchmarkSelection(b *testing.B, count int) {
	ctx := context.Background()
	model := KV()
	index, err := model.Index("profiles")
	if err != nil {
		b.Fatal(err)
	}
	opts := storage.Options{Dir: b.TempDir(), Projection: index.Projection()}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	start := time.Now()
	metas, err := benchdata.Profiles(opts, count)
	build := time.Since(start)
	runtime.ReadMemStats(&after)
	if err != nil {
		b.Fatal(err)
	}
	b.Logf("build=%s rows/s=%.2f alloc-B/row=%.2f allocs/row=%.2f", build, float64(count)/build.Seconds(), float64(after.TotalAlloc-before.TotalAlloc)/float64(count), float64(after.Mallocs-before.Mallocs)/float64(count))
	var primary, sidecar int64
	for _, m := range metas {
		info, err := os.Stat(m.Filepath + ".terms")
		if err != nil {
			b.Fatal(err)
		}
		primary += m.Size
		sidecar += info.Size()
	}
	b.Logf("rows=%d tables=%d primary=%d sidecar=%d", count, len(metas), primary, sidecar)
	db := storage.NewEngine(opts)
	defer db.Close()
	const target = "M500001"
	const key = "profile/0500001"
	terms, err := (Filter{Equal: map[string]string{"value/owner": target, "value/region": "east"}}).terms()
	if err != nil {
		b.Fatal(err)
	}
	b.Run("scan", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			seen, hits := 0, 0
			db.ScanRange(nil, nil, func(k, v []byte) bool {
				logical, _, ok := temporal.ParseVersionStorageKey(string(k))
				if !ok {
					return true
				}
				seen++
				record, ok := temporal.DecodeCheckedVersion(v)
				if !ok {
					b.Fatal(logical)
				}
				_, fields, err := model.decode("profiles", logical, record.Payload)
				if err != nil {
					b.Fatal(err)
				}
				if fields["value/owner"].Token == target && fields["value/region"].Token == "east" {
					if logical != key {
						b.Fatal(logical)
					}
					hits++
				}
				return true
			})
			if seen != count || hits != 1 {
				b.Fatal(seen, hits)
			}
		}
	})
	for _, mode := range []string{"select", "watch"} {
		b.Run(mode, func(b *testing.B) {
			cursor := db.TrackTerms(opts.Projection.Revision, terms...)
			read := func() storage.ProbeStats {
				var rows []storage.LogEntry
				var stats storage.ProbeStats
				var err error
				if mode == "watch" {
					rows, stats, err = cursor.Read(ctx)
				} else {
					rows, stats, err = db.LookupTerms(ctx, opts.Projection.Revision, terms...)
				}
				if err != nil || len(rows) != 1 || string(rows[0].Key) != temporal.VersionStorageKey(key, 1) {
					b.Fatal(err, len(rows))
				}
				return stats
			}
			if mode == "watch" {
				read()
			}
			b.ReportAllocs()
			var s storage.ProbeStats
			// Separate the first index lookup from repeated reads. OS cache
			// state is uncontrolled. Don't add clock probes to the hot watch.
			var first, subsequent time.Duration
			for b.Loop() {
				if mode == "watch" {
					s = read()
					continue
				}
				start := time.Now()
				s = read()
				elapsed := time.Since(start)
				if first == 0 {
					first = elapsed
				} else {
					subsequent += elapsed
				}
			}
			if mode == "select" {
				b.ReportMetric(first.Seconds()*1000, "first-ms")
				if b.N > 1 {
					b.ReportMetric(subsequent.Seconds()*1000/float64(b.N-1), "repeat-ms")
				}
			}
			b.ReportMetric(float64(s.BlocksRead), "candidate-blocks/op")
			b.ReportMetric(float64(s.AnchorBlocks), "anchor-blocks/op")
			b.ReportMetric(float64(s.RowsChecked), "verified/op")
			b.ReportMetric(float64(s.IndexBytes), "index-B/op")
		})
	}

	// Run last. One revision moves the only match out of the selection, the
	// next brings it back. Check both sides of pointer publication and flush.
	b.Run("revision", func(b *testing.B) {
		cursor := db.TrackTerms(opts.Projection.Revision, terms...)
		seq := uint64(1)
		check := func(seq uint64) {
			rows, _, err := cursor.Read(ctx)
			if err != nil || len(rows) != int(seq%2) || (len(rows) > 0 && string(rows[0].Key) != temporal.VersionStorageKey(key, seq)) {
				b.Fatalf("want revision %d, got %d hits, err=%v", seq, len(rows), err)
			}
		}
		check(seq)
		b.ReportAllocs()
		for b.Loop() {
			seq++
			region := "east"
			if seq%2 == 0 {
				region = "west"
			}
			raw := []byte(fmt.Sprintf(`{"owner":"%s","region":"%s"}`, target, region))
			hash := temporal.HashPayload(raw)
			v := temporal.EncodeVersionRecord(temporal.Version{Payload: raw, PersistedHash: hash})
			if err := db.Put([]byte(temporal.VersionStorageKey(key, seq)), v); err != nil {
				b.Fatal(err)
			}
			check(seq - 1)
			head := temporal.EncodeCurrentValue(temporal.CurrentValue{Seq: seq, PayloadHash: hash})
			if err := db.Put([]byte(temporal.CurrentStorageKey(key)), head); err != nil {
				b.Fatal(err)
			}
			check(seq)
		}
		db.Flush()
		check(seq)
	})
}
