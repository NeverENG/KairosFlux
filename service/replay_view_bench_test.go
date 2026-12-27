package service

import (
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

// Build a persistent fixture directly, excluding WAL and setup from replay timing.
func BenchmarkReplayView(b *testing.B)      { benchmarkReplayView(b, 1024) }
func BenchmarkReplayLargeView(b *testing.B) { benchmarkReplayView(b, 100_000) }

func benchmarkReplayView(b *testing.B, count int) {
	kv := setupBenchKV(b)
	ts := NewTemporalStore(kv)
	var want []temporal.Entry
	put := func(key string, v []byte) {
		if err := kv.storage.Put([]byte(key), v); err != nil {
			b.Fatal(err)
		}
	}
	for i := 0; i < count; i++ {
		key := fmt.Sprintf("profile/%06d", i)
		var payload []byte
		for seq := uint64(1); seq <= 4; seq++ {
			payload = []byte(fmt.Sprintf("%s/revision/%d", key, seq))
			put(temporal.VersionStorageKey(key, seq), temporal.EncodeVersionRecord(temporal.Version{Payload: payload, Source: "fixture", WriteNanos: int64(seq), SchemaVer: 1}))
		}
		put(temporal.CurrentStorageKey(key), temporal.EncodeCurrentValue(temporal.CurrentValue{Seq: 4, PayloadHash: temporal.HashPayload(payload)}))
		want = append(want, temporal.Entry{LogicalKey: key, Seq: 4, Payload: payload})
	}
	kv.storage.Flush()
	fingerprint := temporal.Fingerprint(want)
	samples := make([]time.Duration, b.N)
	b.ResetTimer()
	for i := range samples {
		start := time.Now()
		result, err := ts.ReplayFingerprint("profile/", 0)
		samples[i] = time.Since(start)
		if err != nil || result.KeyCount != uint32(count) || len(result.Mismatches) != 0 || result.Fingerprint != fingerprint {
			b.Fatal("replay mismatch", err, result.KeyCount)
		}
	}
	b.StopTimer()
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	for _, p := range []int{50, 95, 99} {
		b.ReportMetric(float64(samples[(len(samples)*p-1)/100].Microseconds()), fmt.Sprintf("p%d-us", p))
	}
	b.ReportMetric(float64(count)*float64(b.N)/b.Elapsed().Seconds(), "keys/s")
}
