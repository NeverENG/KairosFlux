package selection

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"slices"
	"sync"
	"sync/atomic"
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
			measureRefresh(b, workers, read, expected)
		})
	}
}

func measureRefresh(b *testing.B, workers int, read func() (*evidence.Snapshot, error), expected string) {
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
				if err != nil {
					b.Errorf("refresh %d: %v", i, err)
					return
				}
				if got.ID() != expected {
					b.Errorf("sample %d: snapshot %q, want %q", i, got.ID(), expected)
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
	if b.Failed() {
		return
	}
	slices.Sort(durations)
	for _, p := range []int{50, 95, 99} {
		b.ReportMetric(float64(durations[(p*b.N+99)/100-1])/1e6, fmt.Sprintf("p%d-ms", p))
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "req/s")
}

// Keep table generation, initial publication and revision checks outside
// the timed warm HTTP reads. All requests reopen the evidence archive.
func BenchmarkRefreshMillion(b *testing.B)    { benchmarkProfileRefresh(b, 1_000_000, false) }
func BenchmarkRefreshTenMillion(b *testing.B) { benchmarkProfileRefresh(b, 10_000_000, false) }

func BenchmarkRefreshPoolMillion(b *testing.B)    { benchmarkProfileRefresh(b, 1_000_000, true) }
func BenchmarkRefreshPoolTenMillion(b *testing.B) { benchmarkProfileRefresh(b, 10_000_000, true) }

func benchmarkProfileRefresh(b *testing.B, count int, comparePools bool) {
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
	if !comparePools {
		benchmarkRefreshClients(b, read, first.ID())
	} else {
		benchmarkPools(b, client, first.ID(), func(ctx context.Context, c *http.Client) (*evidence.Snapshot, error) {
			return Refresh(ctx, c, srv.URL, archive, scope, "profiles")
		})
	}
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

// Count TCP dial attempts, including speculative dials never used by a
// request. Run the uncapped control last to isolate ephemeral port pressure.
// For sustained runs select only connections=8, 16 or 32.
func benchmarkPools(b *testing.B, client *http.Client, expected string, read func(context.Context, *http.Client) (*evidence.Snapshot, error)) {
	for _, limit := range []int{8, 16, 32, 0} {
		b.Run(fmt.Sprintf("connections=%d", limit), func(b *testing.B) {
			base := client.Transport.(*http.Transport).Clone()
			base.IdleConnTimeout = 90 * time.Second
			c := &http.Client{Transport: base, Timeout: client.Timeout}
			if limit > 0 {
				var err error
				c, err = a2a.NewPooledClient(base, limit, client.Timeout)
				if err != nil {
					b.Fatal(err)
				}
			}
			defer c.CloseIdleConnections()
			var dials atomic.Int64
			ctx := httptrace.WithClientTrace(b.Context(), &httptrace.ClientTrace{ConnectStart: func(_, _ string) { dials.Add(1) }})
			measureRefresh(b, 32, func() (*evidence.Snapshot, error) {
				return read(ctx, c)
			}, expected)
			b.ReportMetric(float64(dials.Load()), "dials")
		})
	}
}
