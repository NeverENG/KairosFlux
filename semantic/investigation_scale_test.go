package semantic

import (
	"math/rand/v2"
	"os"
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
	const width = 32
	requests, workers := 1024, []int{1, 8, 32}
	if os.Getenv("KF_SINGLE_TAIL") == "1" {
		requests, workers = 4096, []int{1}
	}
	for _, agents := range workers {
		for _, shared := range []int{32, 16, 0} {
			round, _ := strconv.Atoi(os.Getenv("KF_EXECUTION_ROUND"))
			rng := rand.New(rand.NewPCG(123, 456+uint64(round)))
			terms := make([]string, requests*width)
			want := make([]int, len(terms))
			for i := range terms {
				k := rng.IntN(n)
				if i%width < shared {
					k = i % width
				}
				terms[i], want[i] = strconv.Itoa(k), 1+k%7
			}
			if round > 0 && agents == 32 {
				cold := make([]time.Duration, requests)
				for offset := 0; offset < requests; offset += agents {
					probe, _ := agentProbe(db, id, e, "batch")
					runCohort(t, probe, agents, terms[offset*width:(offset+agents)*width], want[offset*width:(offset+agents)*width], cold[offset:offset+agents], nil)
				}
				slices.Sort(cold)
				t.Logf("cold agents=%d shared=%d p50=%d p99=%d", agents, shared, cold[requests/2], cold[requests*99/100])
			}
			probe, stats := agentProbe(db, id, e, "batch")
			if round > 0 {
				got, err := probe(t.Context(), terms[:width])
				if err != nil || !slices.Equal(got, want[:width]) {
					t.Fatal(err, got)
				}
			}
			lat := make([]time.Duration, requests)
			var before, after runtime.MemStats
			elapsed := runCohort(t, probe, agents, terms, want, lat, &before)
			runtime.ReadMemStats(&after)
			slices.Sort(lat)
			t.Logf("agents=%d shared=%d requests/s=%.0f p50=%s p99=%s alloc/request=%d %s", agents, shared, float64(requests)/elapsed.Seconds(), lat[requests/2], lat[requests*99/100], (after.TotalAlloc-before.TotalAlloc)/uint64(requests), stats())
		}
	}
}

func runCohort(t *testing.T, probe probeFunc, agents int, terms []string, want []int, lat []time.Duration, before *runtime.MemStats) time.Duration {
	width := len(terms) / len(lat)
	start := make(chan struct{})
	var ready, wg sync.WaitGroup
	ready.Add(agents)
	for worker := range agents {
		wg.Go(func() {
			ready.Done()
			<-start
			for i := worker; i < len(lat); i += agents {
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
	if before != nil {
		runtime.GC()
		runtime.ReadMemStats(before)
	}
	begin := time.Now()
	close(start)
	wg.Wait()
	return time.Since(begin)
}
