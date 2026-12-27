package semantic

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/internal/benchdata"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/storage"
)

// One fixed cycle uses the same physical data for validation and latency
// samples. Keep the fixture and this file portable across engine revisions.
func BenchmarkSemanticCycleTenMillion(b *testing.B) {
	if b.N != 1 {
		b.Fatal("use -benchtime=1x")
	}
	const count = 10_000_000
	const key = "profile/0500001"
	const owner = "M500001"
	model := KV()
	idx, err := model.Index("profiles")
	if err != nil {
		b.Fatal(err)
	}
	opts := storage.Options{Dir: b.TempDir(), Projection: idx.Projection()}
	terms, err := (Filter{Equal: map[string]string{"value/owner": owner, "value/region": "east"}}).terms()
	if err != nil {
		b.Fatal(err)
	}
	var metas []*storage.SSTableMeta
	cyclePhase(b, "build", 1, func() {
		metas, err = benchdata.Profiles(opts, count)
		if err != nil {
			b.Fatal(err)
		}
	})
	var primary, index int64
	for _, m := range metas {
		info, err := os.Stat(m.Filepath + ".terms")
		if err != nil {
			b.Fatal(err)
		}
		primary += m.Size
		index += info.Size()
	}
	b.Logf("tables=%d primary=%d terms=%d", len(metas), primary, index)
	var db *storage.Engine
	cyclePhase(b, "open", 1, func() { db = storage.NewEngine(opts) })
	// Check every published pointer, digest, logical key and decoded pair.
	cyclePhase(b, "audit", 1, func() {
		seen, hits := 0, 0
		var pointer temporal.CurrentValue
		var logical string
		db.ScanRange(nil, nil, func(k, v []byte) bool {
			if pointer.Seq == 0 {
				logical = fmt.Sprintf("profile/%07d", seen)
				var ok bool
				pointer, ok = temporal.DecodeCurrentValue(v)
				if !ok || pointer.Seq != 1 || string(k) != temporal.CurrentStorageKey(logical) {
					b.Fatal("pointer", seen)
				}
				return true
			}
			record, ok := temporal.DecodeCheckedVersion(v)
			if !ok || record.PersistedHash != pointer.PayloadHash || string(k) != temporal.VersionStorageKey(logical, 1) {
				b.Fatal("version", seen)
			}
			_, fields, err := model.decode("profiles", logical, record.Payload)
			got := fields["value/owner"].Token
			if err != nil || got != "M"+strconv.Itoa(seen) || fields["value/region"].Token != "east" {
				b.Fatal("fields", seen, err)
			}
			if got == owner {
				if logical != key {
					b.Fatal(logical)
				}
				hits++
			}
			seen++
			pointer = temporal.CurrentValue{}
			return true
		})
		if seen != count || pointer.Seq != 0 || hits != 1 {
			b.Fatal(seen, hits, pointer)
		}
	})
	ctx := context.Background()
	rev := opts.Projection.Revision
	check := func(n uint64, rows []storage.LogEntry, err error) {
		if err != nil || len(rows) != int(n%2) || len(rows) > 0 && string(rows[0].Key) != temporal.VersionStorageKey(key, n) {
			b.Fatal("selection", n, len(rows), err)
		}
	}
	var stats storage.ProbeStats
	lookup := func() {
		rows, s, err := db.LookupTerms(ctx, rev, terms...)
		check(1, rows, err)
		stats = s
	}
	cyclePhase(b, "first", 1, lookup)
	cyclePhase(b, "select", 32, lookup)
	b.Logf("indexBytes=%d candidates=%d anchors=%d verified=%d", stats.IndexBytes, stats.BlocksRead, stats.AnchorBlocks, stats.RowsChecked)
	cursor := db.TrackTerms(rev, terms...)
	read := func(n uint64) {
		rows, _, err := cursor.Read(ctx)
		check(n, rows, err)
	}
	read(1)
	cyclePhase(b, "watch", 1024, func() { read(1) })
	seq := uint64(1)
	cyclePhase(b, "revision", 100, func() {
		seq++
		region := "east"
		if seq%2 == 0 {
			region = "west"
		}
		body := []byte(fmt.Sprintf(`{"owner":"%s","region":"%s"}`, owner, region))
		hash := temporal.HashPayload(body)
		version := temporal.EncodeVersionRecord(temporal.Version{Payload: body, PersistedHash: hash})
		if err := db.Put([]byte(temporal.VersionStorageKey(key, seq)), version); err != nil {
			b.Fatal(err)
		}
		read(seq - 1)
		head := temporal.EncodeCurrentValue(temporal.CurrentValue{Seq: seq, PayloadHash: hash})
		if err := db.Put([]byte(temporal.CurrentStorageKey(key)), head); err != nil {
			b.Fatal(err)
		}
		read(seq)
	})
	db.Flush()
	read(seq)
	if err := db.Close(); err != nil {
		b.Fatal(err)
	}
	db = storage.NewEngine(opts)
	defer func() {
		if err := db.Close(); err != nil {
			b.Error(err)
		}
	}()
	rows, _, err := db.LookupTerms(ctx, rev, terms...)
	check(seq, rows, err)
	b.Logf("reopened=%d", seq)
}

// Report all nearest-rank quantiles, including clock overhead for short reads.
func cyclePhase(b *testing.B, name string, n int, run func()) {
	lat := make([]time.Duration, n)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	var elapsed time.Duration
	for i := range lat {
		start := time.Now()
		run()
		lat[i] = time.Since(start)
		elapsed += lat[i]
	}
	runtime.ReadMemStats(&after)
	slices.Sort(lat)
	b.Logf("phase=%s n=%d ns=%d p50=%d p95=%d p99=%d bytes=%d allocs=%d", name, n, elapsed.Nanoseconds(), lat[(n*50-1)/100], lat[(n*95-1)/100], lat[(n*99-1)/100], after.TotalAlloc-before.TotalAlloc, after.Mallocs-before.Mallocs)
}
