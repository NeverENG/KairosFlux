package semantic

import (
	"bytes"
	"errors"
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/internal/benchdata"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/storage"
)

func BenchmarkMergeMillion(b *testing.B)    { benchmarkMergeProfiles(b, 1_000_000, 0) }
func BenchmarkMergeTenMillion(b *testing.B) { benchmarkMergeProfiles(b, 10_000_000, 0) }

func BenchmarkMergeShiftTenMillion(b *testing.B) { benchmarkMergeProfiles(b, 10_000_000, 1) }

func BenchmarkMergeOffsets(b *testing.B) {
	for _, tc := range []struct {
		name   string
		offset int
	}{{"aligned", 0}, {"one", 1}, {"cross-block", 65}, {"interleaved", -1}} {
		b.Run(tc.name, func(b *testing.B) { benchmarkMergeProfiles(b, 1_000_000, tc.offset) })
	}
}

// Extra metadata sorts before the profiles, or immediately before each
// 64th profile. It carries no version terms but shifts physical row numbers.
func mergeMarkers(count, offset int) []storage.LogEntry {
	var out []storage.LogEntry
	if offset < 0 {
		for i := 0; i < count; i += 64 {
			out = append(out, storage.LogEntry{Key: []byte(fmt.Sprintf("profile/%07d!", i)), Value: []byte("meta")})
		}
	} else {
		for i := range offset {
			out = append(out, storage.LogEntry{Key: []byte(fmt.Sprintf("meta/%07d", i)), Value: []byte("meta")})
		}
	}
	return out
}

// Measure only the explicit merge. Reopen the output, select one owner,
// then check every pointer, version key and payload against the fixture.
func benchmarkMergeProfiles(b *testing.B, count, offset int) {
	if b.N != 1 {
		b.Fatal("use -benchtime=1x")
	}
	b.StopTimer()
	idx, err := KV().Index("profiles")
	if err != nil {
		b.Fatal(err)
	}
	opts := storage.Options{Dir: b.TempDir(), Projection: idx.Projection()}
	build := time.Now()
	if _, err := benchdata.Profiles(opts, count); err != nil {
		b.Fatal(err)
	}
	markers := mergeMarkers(count, offset)
	if len(markers) != 0 {
		if err := storage.NewSSTable(opts).WriteToSSTable(markers); err != nil {
			b.Fatal(err)
		}
	}
	built := time.Since(build)
	db := storage.NewEngine(opts)
	defer db.Close()
	storage.ResetCompactionStats()
	runtime.GC()
	b.ReportAllocs()
	b.ResetTimer()
	b.StartTimer()
	db.CompactSSTable(0)
	b.StopTimer()
	b.ReportMetric(built.Seconds(), "build-s")
	stats := storage.ReadCompactionStats()
	b.ReportMetric(float64(stats.TermReadBytes), "index-read-B")
	b.ReportMetric(float64(stats.TermReusedRows), "reused-rows")
	n := stats.CompactionBytes
	if n == 0 {
		b.Fatal("no output")
	}
	b.ReportMetric(float64(n), "main-B")
	b.ReportMetric(float64(count)/b.Elapsed().Seconds(), "profiles/s")
	// Probe the live filter and the independently decoded copy. The
	// unpublished version lies between existing keys, inside the table.
	checkPoints := func(db *storage.Engine) {
		b.Helper()
		for j := range 1024 {
			i := (j*7919 + 1) % (count - 1)
			key := fmt.Sprintf("profile/%07d", i)
			if _, err := db.Get([]byte(temporal.VersionStorageKey(key, 2))); !errors.Is(err, storage.ErrKeyNotFound) {
				b.Fatal(i, err)
			}
			v, err := db.Get([]byte(temporal.VersionStorageKey(key, 1)))
			record, ok := temporal.DecodeCheckedVersion(v)
			if err != nil || !ok || string(record.Payload) != fmt.Sprintf(`{"owner":"M%d","region":"east"}`, i) {
				b.Fatal(i, err)
			}
		}
	}
	checkPoints(db)
	if err := db.Close(); err != nil {
		b.Fatal(err)
	}
	db = storage.NewEngine(opts)
	defer db.Close()
	checkPoints(db)
	terms, err := (Filter{Equal: map[string]string{"value/owner": "M500001"}}).terms()
	if err != nil {
		b.Fatal(err)
	}
	rows, s, err := db.LookupTerms(b.Context(), opts.Projection.Revision, terms...)
	if err != nil || len(rows) != 1 || string(rows[0].Key) != temporal.VersionStorageKey("profile/0500001", 1) || s.FallbackBlocks != 0 {
		b.Fatal(rows, s, err)
	}
	start := time.Now()
	seen, extra := 0, 0
	var key string
	var hash string
	err = db.ScanRangeChecked(nil, nil, func(k, v []byte) bool {
		if extra < len(markers) && (offset > 0 || seen == extra*128) {
			if !bytes.Equal(k, markers[extra].Key) || !bytes.Equal(v, markers[extra].Value) {
				b.Fatal("wrong metadata", extra)
			}
			extra++
			return true
		}
		if seen%2 == 0 {
			key = fmt.Sprintf("profile/%07d", seen/2)
			hash = temporal.HashPayload([]byte(fmt.Sprintf(`{"owner":"M%d","region":"east"}`, seen/2)))
			if string(k) != temporal.CurrentStorageKey(key) || !bytes.Equal(v, temporal.EncodeCurrentValue(temporal.CurrentValue{Seq: 1, PayloadHash: hash})) {
				b.Fatal(seen)
			}
		} else {
			record, ok := temporal.DecodeCheckedVersion(v)
			if !ok || string(k) != temporal.VersionStorageKey(key, 1) || temporal.HashPayload(record.Payload) != hash {
				b.Fatal(seen)
			}
		}
		seen++
		return true
	})
	if err != nil || seen != 2*count || extra != len(markers) {
		b.Fatal(seen, err)
	}
	b.Logf("checked=%d metadata=%d verify=%s", seen, extra, time.Since(start))
}
