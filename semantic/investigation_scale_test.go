package semantic

import (
	"math/rand/v2"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
)

// Each cohort asks 1024 questions against the same immutable column.
// In the overlap case only the first half of each question is common.
func runInvestigations(t *testing.T, db *kf.Engine, id string, e Endpoint, n int) {
	const requests, width = 1024, 32
	for _, agents := range []int{1, 8, 32} {
		for _, shared := range []int{32, 16, 0} {
			rng := rand.New(rand.NewPCG(123, 456))
			terms := make([]string, requests*width)
			want := make([]int, len(terms))
			for i := range terms {
				k := rng.IntN(n)
				if i%width < shared {
					k = i % width
				}
				terms[i], want[i] = strconv.Itoa(k), 1+k%7
			}
			probe, stats := agentProbe(db, id, e, "batch")
			lat := make([]time.Duration, requests)
			start := make(chan struct{})
			var ready, wg sync.WaitGroup
			ready.Add(agents)
			for worker := range agents {
				wg.Go(func() {
					ready.Done()
					<-start
					for i := worker; i < requests; i += agents {
						l, r := i*width, (i+1)*width
						at := time.Now()
						got, err := probe(t.Context(), terms[l:r])
						lat[i] = time.Since(at)
						if err != nil || !slices.Equal(got, want[l:r]) {
							t.Errorf("request=%d got=%v err=%v", i, got, err)
							return
						}
					}
				})
			}
			ready.Wait()
			runtime.GC()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			begin := time.Now()
			close(start)
			wg.Wait()
			elapsed := time.Since(begin)
			runtime.ReadMemStats(&after)
			slices.Sort(lat)
			t.Logf("agents=%d shared=%d requests/s=%.0f p50=%s p99=%s alloc/request=%d %s", agents, shared, requests/elapsed.Seconds(), lat[requests/2], lat[requests*99/100], (after.TotalAlloc-before.TotalAlloc)/requests, stats())
		}
	}
}
