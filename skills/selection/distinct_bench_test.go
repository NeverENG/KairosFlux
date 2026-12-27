package selection

import (
	"fmt"
	"net/http/httptest"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

// Distinct, operator-approved filters on one database. Each client owns
// one endpoint and revision history. No arbitrary queries cross the wire.
func BenchmarkDistinctTenMillion(b *testing.B) { benchmarkDistinct(b, 10_000_000) }
func BenchmarkDistinctSmall(b *testing.B)      { benchmarkDistinct(b, 16384) }

func benchmarkDistinct(b *testing.B, count int) {
	if b.N != 1 {
		b.Fatal("use -benchtime=1x")
	}
	f := startProfiles(b, count)
	type subject struct {
		srv                 *httptest.Server
		scope               evidence.Scope
		id                  int
		key, body, snapshot string
		seq                 uint64
	}
	number := 0
	for _, n := range []int{1, 8, 32} {
		users := make([]subject, n)
		for j := range users {
			id := (10001 + number*210073) % count
			number++
			owner := fmt.Sprintf("M%d", id)
			watch, err := f.idx.Watch(f.db, semantic.Filter{Equal: map[string]string{"value/owner": owner, "value/region": "east"}})
			if err != nil {
				b.Fatal(err)
			}
			scope := evidence.Scope{Name: "profile/" + owner, Until: 1000}
			skill, err := Skill(watch, f.archive, scope, 1)
			if err != nil {
				b.Fatal(err)
			}
			handler, err := a2a.NewHandler("http://localhost", "profiles", "test", skill)
			if err != nil {
				b.Fatal(err)
			}
			srv := httptest.NewServer(handler)
			b.Cleanup(srv.Close)
			srv.Client().Timeout = 30 * time.Second
			users[j] = subject{srv: srv, scope: scope, id: id, key: fmt.Sprintf("profile/%07d", id), body: fmt.Sprintf(`{"owner":"M%d","region":"east"}`, id), seq: 1}
		}
		for _, phase := range []string{"initial", "repeat", "revision"} {
			waves := 64
			if phase == "revision" && count == 10_000_000 {
				waves = 4
			}
			if phase == "initial" {
				waves = 1
			}
			var elapsed time.Duration
			var allocations uint64
			var samples, changed, unrelated []time.Duration
			for round := range waves {
				target := -1
				if phase == "revision" {
					target = round % n
					u := &users[target]
					u.seq++
					u.body = fmt.Sprintf(`{"owner":"M%d","region":"east","revision":%d}`, u.id, u.seq)
					seq, err := f.db.PutVersioned(u.key, []byte(u.body), int64(u.seq), "fixture", 1)
					if err != nil || seq != u.seq {
						b.Fatal(seq, err)
					}
				}
				durations := make([]time.Duration, n)
				results := make([]*evidence.Snapshot, n)
				var before, after runtime.MemStats
				var wg sync.WaitGroup
				start := make(chan struct{})
				for i := range users {
					wg.Go(func() {
						u := users[i]
						<-start
						begin := time.Now()
						s, err := Refresh(b.Context(), u.srv.Client(), u.srv.URL, f.archive, u.scope, "profiles")
						durations[i] = time.Since(begin)
						if err != nil {
							b.Errorf("refresh %s: %v", u.key, err)
							return
						}
						results[i] = s
					})
				}
				runtime.ReadMemStats(&before)
				begin := time.Now()
				close(start)
				wg.Wait()
				elapsed += time.Since(begin)
				runtime.ReadMemStats(&after)
				allocations += after.TotalAlloc - before.TotalAlloc
				if b.Failed() {
					return
				}
				for i, s := range results {
					u := &users[i]
					view := s.Sources()["profiles"]
					pin, ok := view.Lookup(u.key)
					if !ok || len(view.Keys()) != 1 || view.Complete() || pin.Seq != u.seq {
						b.Fatal("wrong cut", u.key, pin)
					}
					body, err := s.Resolve(pin)
					if err != nil || string(body) != u.body {
						b.Fatal("wrong payload", u.key, err)
					}
					if u.snapshot != "" && (s.ID() != u.snapshot) != (target == i) {
						b.Fatal("unexpected snapshot change", phase, u.key)
					}
					u.snapshot = s.ID()
					if target == i {
						changed = append(changed, durations[i])
					} else if target >= 0 {
						unrelated = append(unrelated, durations[i])
					}
				}
				samples = append(samples, durations...)
			}
			report := func(name string, d []time.Duration) {
				if len(d) == 0 {
					return
				}
				slices.Sort(d)
				q := func(p int) float64 { return float64(d[(p*len(d)-1)/100]) / 1e6 }
				b.Logf("clients=%d phase=%s group=%s samples=%d p50=%.4f p95=%.4f p99=%.4f ms", n, phase, name, len(d), q(50), q(95), q(99))
			}
			report("all", samples)
			report("changed", changed)
			report("unrelated", unrelated)
			b.Logf("clients=%d phase=%s rate=%.1f req/s bytes=%d B/req", n, phase, float64(len(samples))/elapsed.Seconds(), allocations/uint64(len(samples)))
		}
	}
}
