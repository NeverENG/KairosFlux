package semantic

import (
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/storage"
)

// One published version per key. Build SSTables outside the timed region.
// This measures selection, not WAL throughput or the cost of snapshot capture.
func BenchmarkSemanticMillion(b *testing.B)    { benchmarkSelection(b, 1_000_000) }
func BenchmarkSemanticTenMillion(b *testing.B) { benchmarkSelection(b, 10_000_000) }

func benchmarkSelection(b *testing.B, count int) {
	const batch = 16384
	ctx := context.Background()
	model := KV()
	index, err := model.Index("profiles")
	if err != nil {
		b.Fatal(err)
	}
	opts := storage.Options{Dir: b.TempDir(), Projection: index.Projection()}
	tables := storage.NewSSTable(opts)
	for start := 0; start < count; start += batch {
		rows := make([]storage.LogEntry, 0, 2*batch)
		for i := start; i < min(start+batch, count); i++ {
			k := fmt.Sprintf("profile/%07d", i)
			body := []byte(fmt.Sprintf(`{"owner":"M%d","region":"east"}`, i))
			hash := temporal.HashPayload(body)
			rows = append(rows, storage.LogEntry{Key: []byte(temporal.CurrentStorageKey(k)), Value: temporal.EncodeCurrentValue(temporal.CurrentValue{Seq: 1, PayloadHash: hash})},
				storage.LogEntry{Key: []byte(temporal.VersionStorageKey(k, 1)), Value: temporal.EncodeVersionRecord(temporal.Version{Payload: body, PersistedHash: hash})})
		}
		if err := tables.WriteToSSTable(rows); err != nil {
			b.Fatal(err)
		}
	}
	var primary, sidecar int64
	for _, m := range tables.Metas() {
		info, err := os.Stat(m.Filepath + ".terms")
		if err != nil {
			b.Fatal(err)
		}
		primary += m.Size
		sidecar += info.Size()
	}
	b.Logf("rows=%d tables=%d primary=%d sidecar=%d", count, len(tables.Metas()), primary, sidecar)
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
			for b.Loop() {
				s = read()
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
