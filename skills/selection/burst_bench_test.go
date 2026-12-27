package selection

import (
	"flag"
	"fmt"
	"net/http/httptest"
	"os"
	"runtime"
	"runtime/trace"
	"slices"
	"sync"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

// Limit tracing to the measured waves. Whole-process -test.trace also
// records the ten-million-key setup and recovery, obscuring short waits.
var burstTrace = flag.String("burst.trace", "", "new trace file for one BenchmarkBurst run")

func startBurstTrace(b *testing.B) func() {
	b.Helper()
	if *burstTrace == "" {
		return func() {}
	}
	f, err := os.OpenFile(*burstTrace, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		b.Fatal(err)
	}
	if err := trace.Start(f); err != nil {
		f.Close()
		b.Fatal(err)
	}
	stop := sync.OnceFunc(func() {
		trace.Stop()
		if err := f.Close(); err != nil {
			b.Error(err)
		}
	})
	b.Cleanup(stop)
	return stop
}

func BenchmarkBurstTenMillion(b *testing.B) { benchmarkBurst(b, 10_000_000) }
func BenchmarkBurstSmall(b *testing.B)      { benchmarkBurst(b, 16384) }

// A source commits 64 distinct revisions before each read wave. Eight
// subscriptions change and 24 stay stable. Every fourth agent polls every
// third wave. Selection returns the latest state, not an ordered change feed.
func benchmarkBurst(b *testing.B, count int) {
	if b.N != 1 {
		b.Fatal("use -benchtime=1x")
	}
	const writers, agents, affected, waves = 64, 32, 8, 24
	f := startProfiles(b, count)
	type receiptCut struct {
		seq uint64
		id  string
	}
	type subscriber struct {
		server  *httptest.Server
		scope   evidence.Scope
		history []receiptCut
	}
	var users [agents]subscriber
	id := func(i int) int { return i*(count/96) + 1 }
	key := func(i int) string { return fmt.Sprintf("profile/%07d", id(i)) }
	payload := func(i int, seq uint64) string {
		region := "east"
		if seq%2 == 0 {
			region = "west"
		}
		return fmt.Sprintf(`{"owner":"M%d","region":"%s"}`, id(i), region)
	}
	for i := range users {
		u := &users[i]
		owner := fmt.Sprintf("M%d", id(i))
		u.scope = evidence.Scope{Name: "burst/" + owner, Until: 1000}
		watch, err := f.idx.Watch(f.db, semantic.Filter{Equal: map[string]string{"value/owner": owner, "value/region": "east"}})
		if err != nil {
			b.Fatal(err)
		}
		skill, err := Skill(watch, f.archive, u.scope, 1)
		if err != nil {
			b.Fatal(err)
		}
		h, err := a2a.NewHandler("http://localhost", "profiles", "burst", skill)
		if err != nil {
			b.Fatal(err)
		}
		u.server = httptest.NewServer(h)
		b.Cleanup(u.server.Close)
		u.server.Client().Timeout = 30 * time.Second
	}
	check := func(s *evidence.Snapshot, i int, seq uint64) {
		b.Helper()
		v, ok := s.Sources()["profiles"]
		if !ok || v.Complete() || s.Scope() != users[i].scope || len(v.Keys()) != int(seq%2) {
			b.Fatal("scope or count", i, seq)
		}
		if seq%2 != 0 {
			pin, ok := v.Lookup(key(i))
			if !ok || pin.Seq != seq {
				b.Fatal(i, seq, pin)
			}
			raw, err := s.Resolve(pin)
			if err != nil || string(raw) != payload(i, seq) {
				b.Fatal(i, seq, err)
			}
		}
	}
	published := func(i int) int {
		if i < affected {
			return i
		}
		return i + agents - affected
	}
	var writes, changed, stable, lateChanged, lateStable []time.Duration
	var elapsed, writeElapsed time.Duration
	var allocated, allocs uint64
	var stopTrace func()
	for wave := 0; wave <= waves; wave++ {
		if wave == 1 {
			stopTrace = startBurstTrace(b)
		}
		var wg sync.WaitGroup
		if wave > 0 {
			gate := make(chan struct{})
			var latency [writers]time.Duration
			next := uint64(wave + 1)
			for j := range writers {
				wg.Go(func() {
					i := published(j)
					k, v := key(i), []byte(payload(i, next))
					<-gate
					start := time.Now()
					n, err := f.db.PutVersioned(k, v, int64(next), "burst", 1)
					latency[j] = time.Since(start)
					if err != nil || n != next {
						b.Error(i, n, err)
					}
				})
			}
			region := trace.StartRegion(b.Context(), "burst.write")
			start := time.Now()
			close(gate)
			wg.Wait()
			writeElapsed += time.Since(start)
			region.End()
			writes = append(writes, latency[:]...)
			if b.Failed() {
				b.FailNow()
			}
		}
		gate := make(chan struct{})
		var results [agents]*evidence.Snapshot
		var latency [agents]time.Duration
		for i := range users {
			if i%4 == 0 && wave%3 != 0 {
				continue
			}
			wg.Go(func() {
				u := &users[i]
				<-gate
				start := time.Now()
				s, err := Refresh(b.Context(), u.server.Client(), u.server.URL, f.archive, u.scope, "profiles")
				latency[i] = time.Since(start)
				if err != nil {
					b.Error(i, err)
					return
				}
				results[i] = s
			})
		}
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		region := trace.StartRegion(b.Context(), "burst.refresh")
		start := time.Now()
		close(gate)
		wg.Wait()
		region.End()
		if wave > 0 {
			elapsed += time.Since(start)
			runtime.ReadMemStats(&after)
			allocated += after.TotalAlloc - before.TotalAlloc
			allocs += after.Mallocs - before.Mallocs
		}
		if b.Failed() {
			b.FailNow()
		}
		for i, s := range results {
			if i%4 == 0 && wave%3 != 0 {
				continue
			}
			u := &users[i]
			seq := uint64(1)
			if i < affected {
				seq += uint64(wave)
			}
			check(s, i, seq)
			if wave > 0 {
				prev := u.history[len(u.history)-1]
				if (prev.id != s.ID()) != (i < affected) {
					b.Fatal("receipt", i, wave)
				}
				switch {
				case i < affected && i%4 == 0:
					lateChanged = append(lateChanged, latency[i])
				case i < affected:
					changed = append(changed, latency[i])
				case i%4 == 0:
					lateStable = append(lateStable, latency[i])
				default:
					stable = append(stable, latency[i])
				}
			}
			u.history = append(u.history, receiptCut{seq, s.ID()})
		}
	}
	stopTrace()
	for _, u := range users {
		u.server.Close()
	}
	f.close()
	db, err := kf.Open(f.dbOpts)
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	archive, err := kf.Open(f.archiveOpts)
	if err != nil {
		b.Fatal(err)
	}
	defer archive.Close()
	checked := 0
	for i, u := range users {
		for _, c := range u.history {
			s, err := evidence.Open(b.Context(), archive, c.id)
			if err != nil {
				b.Fatal(err)
			}
			check(s, i, c.seq)
			checked++
		}
	}
	for j := range writers {
		i := published(j)
		for n := uint64(1); n <= waves+1; n++ {
			v, ok, err := db.GetVersion(key(i), n)
			if err != nil || !ok || string(v.Payload) != payload(i, n) {
				b.Fatal(i, n, err)
			}
		}
		v, ok, err := db.CurrentVersion(key(i))
		if err != nil || !ok || v.Seq != waves+1 {
			b.Fatal(i, v, err)
		}
	}
	for name, d := range map[string][]time.Duration{"writes": writes, "changed": changed, "stable": stable, "lateChanged": lateChanged, "lateStable": lateStable} {
		slices.Sort(d)
		q := func(p int) float64 { return float64(d[(p*len(d)-1)/100]) / 1e6 }
		b.Logf("group=%s n=%d p50=%.4f p95=%.4f p99=%.4f ms", name, len(d), q(50), q(95), q(99))
	}
	n := checked - agents
	b.Logf("checked=%d versions=%d http/s=%.2f versions/s=%.2f B/req=%d allocs/req=%d", checked, writers*(waves+1), float64(n)/elapsed.Seconds(), float64(len(writes))/writeElapsed.Seconds(), allocated/uint64(n), allocs/uint64(n))
}
