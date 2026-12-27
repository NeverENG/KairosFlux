package selection

import (
	"context"
	"fmt"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

// Clients request the same approved watch. Each sample includes the HTTP
// round trip and opening every pinned block in the separate evidence archive.
func BenchmarkConcurrentRefresh(b *testing.B) {
	idx, err := semantic.KV().Index("profiles")
	if err != nil {
		b.Fatal(err)
	}
	db, err := kf.NewEmbedded(kf.Options{DataDir: b.TempDir(), Projection: idx.Projection()})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	archive, err := kf.NewEmbedded(kf.Options{DataDir: b.TempDir()})
	if err != nil {
		b.Fatal(err)
	}
	defer archive.Close()
	for i := range 128 {
		if _, err := db.PutVersioned(fmt.Sprintf("p:%03d", i), []byte(fmt.Sprintf(`{"ref":"M%d","item":%d}`, i%16, i)), 1, "fixture", 1); err != nil {
			b.Fatal(err)
		}
	}
	watch, err := idx.Watch(db, semantic.Filter{Contains: []string{"M0"}})
	if err != nil {
		b.Fatal(err)
	}
	scope := evidence.Scope{Name: "profile/M0", Until: 10}
	skill, err := Skill(watch, archive, scope, 8)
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
	client.Timeout = 10 * time.Second
	read := func() (*evidence.Snapshot, error) {
		return Refresh(context.Background(), client, srv.URL, archive, scope, "profiles")
	}
	first, err := read()
	if err != nil || len(first.Sources()["profiles"].Keys()) != 8 {
		b.Fatal("invalid fixture", err)
	}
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
						if err != nil || got.ID() != first.ID() {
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
