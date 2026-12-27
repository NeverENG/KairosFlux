package selection

import (
	"fmt"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/benchdata"
	"github.com/ChronoBrew/KairosFlux/semantic"
	"github.com/ChronoBrew/KairosFlux/storage"
)

func benchmarkRefreshClients(b *testing.B, read func() (*evidence.Snapshot, error), expected string) {
	for _, workers := range []int{1, 8, 32} {
		b.Run(fmt.Sprintf("clients=%d", workers), func(b *testing.B) {
			durations := make([]time.Duration, b.N)
			var wg sync.WaitGroup
			start := make(chan struct{})
			for w := range min(workers, b.N) {
				wg.Go(func() {
					<-start
					for i := w; i < b.N; i += workers {
						begin := time.Now()
						got, err := read()
						durations[i] = time.Since(begin)
						if err != nil || got.ID() != expected {
							b.Errorf("sample %d inconsistent: %v", i, err)
							return
						}
					}
				})
			}
			b.ReportAllocs()
			b.ResetTimer()
			close(start)
			wg.Wait()
			b.StopTimer()
			slices.Sort(durations)
			for _, p := range []int{50, 95, 99} {
				b.ReportMetric(float64(durations[(p*b.N+99)/100-1])/1e6, fmt.Sprintf("p%d-ms", p))
			}
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "req/s")
		})
	}
}

// Keep table generation, initial publication and revision checks outside
// the timed warm HTTP reads. All requests reopen the evidence archive.
func BenchmarkRefreshMillion(b *testing.B)    { benchmarkProfileRefresh(b, 1_000_000) }
func BenchmarkRefreshTenMillion(b *testing.B) { benchmarkProfileRefresh(b, 10_000_000) }

func benchmarkProfileRefresh(b *testing.B, count int) {
	idx, err := semantic.KV().Index("profiles")
	if err != nil {
		b.Fatal(err)
	}
	opts := kf.Options{DataDir: b.TempDir(), Projection: idx.Projection()}
	metas, err := benchdata.Profiles(storage.Options{Dir: opts.DataDir, Projection: opts.Projection}, count)
	if err != nil {
		b.Fatal(err)
	}
	b.Logf("rows=%d tables=%d", count, len(metas))
	db, err := kf.NewEmbedded(opts)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	archive, err := kf.NewEmbedded(kf.Options{DataDir: b.TempDir()})
	if err != nil {
		b.Fatal(err)
	}
	defer archive.Close()
	const key = "profile/0500001"
	const east = `{"owner":"M500001","region":"east"}`
	watch, err := idx.Watch(db, semantic.Filter{Equal: map[string]string{"value/owner": "M500001", "value/region": "east"}})
	if err != nil {
		b.Fatal(err)
	}
	scope := evidence.Scope{Name: "profile/M500001", Until: 100}
	skill, err := Skill(watch, archive, scope, 1)
	if err != nil {
		b.Fatal(err)
	}
	h, err := a2a.NewHandler("http://localhost", "profiles", "test", skill)
	if err != nil {
		b.Fatal(err)
	}
	srv := httptest.NewServer(h)
	defer srv.Close()
	client := srv.Client()
	client.Timeout = 30 * time.Second
	read := func() (*evidence.Snapshot, error) {
		return Refresh(b.Context(), client, srv.URL, archive, scope, "profiles")
	}
	check := func(s *evidence.Snapshot, seq uint64) {
		b.Helper()
		v := s.Sources()["profiles"]
		if len(v.Keys()) != int(seq%2) || v.Complete() {
			b.Fatal("invalid cut", seq, v.Keys())
		}
		if seq%2 == 0 {
			return
		}
		pin, ok := v.Lookup(key)
		body, err := s.Resolve(pin)
		if !ok || pin.Seq != seq || err != nil || string(body) != east {
			b.Fatal("invalid evidence", seq, pin, err)
		}
	}
	start := time.Now()
	first, err := read()
	if err != nil {
		b.Fatal(err)
	}
	b.Logf("initial=%s", time.Since(start))
	check(first, 1)
	benchmarkRefreshClients(b, read, first.ID())
	for seq := uint64(2); seq <= 11; seq++ {
		body := east
		if seq%2 == 0 {
			body = `{"owner":"M500001","region":"west"}`
		}
		got, err := db.PutVersioned(key, []byte(body), int64(seq), "fixture", 1)
		if err != nil || got != seq {
			b.Fatal(got, err)
		}
		next, err := read()
		if err != nil {
			b.Fatal(err)
		}
		check(next, seq)
	}
	replay, err := evidence.Open(b.Context(), archive, first.ID())
	if err != nil {
		b.Fatal(err)
	}
	check(replay, 1)
	b.Log("verified 10 revisions and replayed original snapshot")
}
