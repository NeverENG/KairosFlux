package semantic

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

type probeFunc func(context.Context, []string) ([]int, error)

// Independent in-process agent loops over one immutable investigation.
// Point latency is per request; batch latency is per 32-term request.
func TestAgentPoolScale(t *testing.T) {
	n, _ := strconv.Atoi(os.Getenv("KF_SCALE_TERMS"))
	if n < 1000 {
		t.Skip("set KF_SCALE_TERMS >= 1000")
	}
	opts := kf.Options{DataDir: t.TempDir(), MemTableMaxInflightBytes: 16 << 20}
	db, err := kf.NewEmbedded(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if db != nil {
			db.Close()
		}
	}()
	id, endpoint := buildAgentSurvey(t, db, n)
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	db = nil
	runtime.GC()
	db, err = kf.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("terms=%d root=%s", n, id)
	if os.Getenv("KF_INVESTIGATION") == "1" {
		runInvestigations(t, db, id, endpoint, n)
		return
	}
	for _, agents := range []int{1, 8, 32} {
		modes := []string{"hot", "mixed", "random", "batch"}
		if os.Getenv("KF_SERIAL_CONTROL") == "1" {
			modes = append(modes, "serial")
		}
		for _, mode := range modes {
			const total = 8192
			width := 1
			if mode == "batch" || mode == "serial" {
				width = 32
			}
			probe, stats := agentProbe(db, id, endpoint, mode)
			rng := rand.New(rand.NewPCG(47, 91))
			terms := make([]string, total)
			expected := make([]int, total)
			for i := range terms {
				x := rng.IntN(n)
				if mode == "hot" || mode == "mixed" && i%5 != 0 {
					x = rng.IntN(64)
				}
				terms[i] = strconv.Itoa(x)
				expected[i] = 1 + x%7
			}
			samples := make([]time.Duration, total/width)
			start := make(chan struct{})
			var ready, wg sync.WaitGroup
			ready.Add(agents)
			for worker := range agents {
				wg.Go(func() {
					ready.Done()
					<-start
					for i := worker; i < len(samples); i += agents {
						j := width * i
						begin := time.Now()
						values, err := probe(t.Context(), terms[j:j+width])
						samples[i] = time.Since(begin)
						if err != nil || !slices.Equal(values, expected[j:j+width]) {
							t.Errorf("%s worker=%d request=%d err=%v", mode, worker, i, err)
							return
						}
					}
				})
			}
			ready.Wait()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			begin := time.Now()
			close(start)
			wg.Wait()
			elapsed := time.Since(begin)
			runtime.ReadMemStats(&after)
			slices.Sort(samples)
			t.Logf("agents=%d mode=%s width=%d terms/s=%.0f p50=%s p99=%s alloc/term=%d %s", agents, mode, width, total/elapsed.Seconds(), samples[len(samples)/2], samples[len(samples)*99/100], (after.TotalAlloc-before.TotalAlloc)/total, stats())
		}
	}
}

func serialAgent(a evidence.Reader, id string, e Endpoint) probeFunc {
	return func(ctx context.Context, tokens []string) ([]int, error) {
		values := make([]int, len(tokens))
		for i, k := range tokens {
			n, ok, err := KV().TermCount(ctx, a, id, "cut", e, k)
			if err != nil || !ok {
				return nil, fmt.Errorf("term %q found=%t: %v", k, ok, err)
			}
			values[i] = n
		}
		return values, nil
	}
}

func buildAgentSurvey(t *testing.T, db *kf.Engine, n int) (string, Endpoint) {
	t.Helper()
	endpoint := Endpoint{Family: Family{Source: "signals", Template: "*"}, Path: "value"}
	c := column{counts: make(map[string]int, n)}
	for i := range n {
		c.counts[strconv.Itoa(i)] = 1 + i%7
		c.field.Usable += 1 + i%7
	}
	c.field.Kinds = map[string]int{"string": c.field.Usable}
	col, err := c.persist(t.Context(), db)
	if err != nil {
		t.Fatal(err)
	}
	fid, err := putSurvey(db, savedFamily{Family: endpoint.Family, Rows: c.field.Usable, Columns: map[string]savedColumn{endpoint.Path: col}})
	if err != nil {
		t.Fatal(err)
	}
	id, err := putSurvey(db, surveyRoot{Snapshot: "cut", Revision: KV().Revision, Domain: "signals", MinDistinct: 2, Families: []string{fid}})
	if err != nil {
		t.Fatal(err)
	}
	return id, endpoint
}
