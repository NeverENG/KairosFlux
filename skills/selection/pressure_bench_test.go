package selection

import (
	"fmt"
	"net/http/httptest"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/semantic"
	"github.com/ChronoBrew/KairosFlux/storage"
)

func BenchmarkPressureMillion(b *testing.B)    { benchmarkPressure(b, 1_000_000, 16) }
func BenchmarkPressureTenMillion(b *testing.B) { benchmarkPressure(b, 10_000_000, 16) }

// A few writes after a bulk load should not have to rewrite the whole
// dataset. Check both the current answer and every prior archived cut.
func BenchmarkPressureExtendedTenMillion(b *testing.B) { benchmarkPressure(b, 10_000_000, 64) }

func benchmarkPressure(b *testing.B, count, revisions int) {
	if b.N != 1 {
		b.Fatal("use -benchtime=1x")
	}
	b.StopTimer()
	b.ReportMetric(0, "ns/op")
	const agents = 8
	finalSeq := uint64(1 + revisions/agents)
	f := startProfilesWithBudget(b, count, 1024)
	type cut struct {
		seq uint64
		id  string
	}
	type agent struct {
		server     *httptest.Server
		scope      evidence.Scope
		key, owner string
		filter     semantic.Filter
		history    []cut
	}
	var users [agents]agent
	for i := range users {
		id := 1 + i*(count/agents)
		u := &users[i]
		u.owner = fmt.Sprintf("M%d", id)
		u.key = fmt.Sprintf("profile/%07d", id)
		u.scope = evidence.Scope{Name: "pressure/" + u.owner, Until: 1000}
		u.filter = semantic.Filter{Equal: map[string]string{"value/owner": u.owner, "value/region": "east"}}
		w, err := f.idx.Watch(f.db, u.filter)
		if err != nil {
			b.Fatal(err)
		}
		skill, err := Skill(w, f.archive, u.scope, 1)
		if err != nil {
			b.Fatal(err)
		}
		h, err := a2a.NewHandler("http://localhost", "profiles", "profile changes", skill)
		if err != nil {
			b.Fatal(err)
		}
		u.server = httptest.NewServer(h)
		b.Cleanup(u.server.Close)
		u.server.Client().Timeout = 30 * time.Second
	}
	payload := func(u *agent, seq uint64) string {
		region := "east"
		if seq%2 == 0 {
			region = "west"
		}
		return fmt.Sprintf(`{"owner":"%s","region":"%s"}`, u.owner, region)
	}
	check := func(u *agent, s *evidence.Snapshot, seq uint64) {
		b.Helper()
		v, ok := s.Sources()["profiles"]
		if !ok || v.Complete() || len(v.Keys()) != int(seq%2) {
			b.Fatal(u.key, seq, "bad coverage or count")
		}
		if seq%2 == 1 {
			pin, ok := v.Lookup(u.key)
			if !ok || pin.Seq != seq {
				b.Fatal(u.key, seq, pin)
			}
			raw, err := s.Resolve(pin)
			if err != nil || string(raw) != payload(u, seq) {
				b.Fatal(u.key, seq, err)
			}
		}
	}
	var changed, stable, writes []time.Duration
	var elapsed time.Duration
	var allocated uint64
	storage.ResetCompactionStats()
	for wave := 0; wave <= revisions; wave++ {
		target := (wave - 1) % agents
		if wave > 0 {
			u := &users[target]
			next := u.history[wave-1].seq + 1
			start := time.Now()
			seq, err := f.db.PutVersioned(u.key, []byte(payload(u, next)), int64(next), "pressure", 1)
			writes = append(writes, time.Since(start))
			if err != nil || seq != next {
				b.Fatal(seq, next, err)
			}
		}
		var wg sync.WaitGroup
		gate := make(chan struct{})
		var results [agents]*evidence.Snapshot
		var durations [agents]time.Duration
		for i := range users {
			wg.Go(func() {
				u := &users[i]
				<-gate
				start := time.Now()
				s, err := Refresh(b.Context(), u.server.Client(), u.server.URL, f.archive, u.scope, "profiles")
				durations[i] = time.Since(start)
				if err != nil {
					b.Error(err)
					return
				}
				results[i] = s
			})
		}
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		start := time.Now()
		close(gate)
		wg.Wait()
		if wave > 0 {
			elapsed += time.Since(start)
			runtime.ReadMemStats(&after)
			allocated += after.TotalAlloc - before.TotalAlloc
		}
		if b.Failed() {
			b.FailNow()
		}
		for i, s := range results {
			u := &users[i]
			seq := uint64(1)
			if wave > 0 {
				last := u.history[wave-1]
				seq = last.seq
				if (last.id != s.ID()) != (target == i) {
					b.Fatal("unexpected receipt change", wave, i)
				}
				if i == target {
					seq++
					changed = append(changed, durations[i])
				} else {
					stable = append(stable, durations[i])
				}
			}
			check(u, s, seq)
			u.history = append(u.history, cut{seq, s.ID()})
		}
	}
	for _, u := range users {
		u.server.Close()
	}
	start := time.Now()
	f.close()
	stats := storage.ReadCompactionStats()
	b.Logf("close=%s flush=%d compaction=%d", time.Since(start), stats.FlushBytes, stats.CompactionBytes)
	if stats.FlushBytes == 0 || stats.CompactionBytes == 0 {
		b.Fatal("pressure or merge not exercised")
	}
	start = time.Now()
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
	b.Logf("reopen=%s", time.Since(start))
	for i := range users {
		u := &users[i]
		for _, c := range u.history {
			s, err := evidence.Open(b.Context(), archive, c.id)
			if err != nil {
				b.Fatal(err)
			}
			check(u, s, c.seq)
		}
		w, err := f.idx.Watch(db, u.filter)
		if err != nil {
			b.Fatal(err)
		}
		src, _, err := w.Read(b.Context(), "reopen")
		if err != nil || len(src.Cut.Refs) != 1 || src.Cut.Refs[0].Seq != finalSeq || src.Cut.Refs[0].Key != u.key {
			b.Fatal(u.key, src.Cut, err)
		}
		for seq := uint64(1); seq <= finalSeq; seq++ {
			v, ok, err := db.GetVersion(u.key, seq)
			if err != nil || !ok || string(v.Payload) != payload(u, seq) {
				b.Fatal(u.key, seq, err)
			}
		}
	}
	for name, samples := range map[string][]time.Duration{"writes": writes, "changed": changed, "stable": stable} {
		slices.Sort(samples)
		q := func(p int) float64 { return float64(samples[(p*len(samples)-1)/100]) / 1e6 }
		b.Logf("%s n=%d p50=%.3f p95=%.3f p99=%.3f ms", name, len(samples), q(50), q(95), q(99))
	}
	b.ReportMetric(float64(agents*revisions)/elapsed.Seconds(), "http/s")
	b.Logf("checked=%d http/s=%.2f bytes/http=%d", agents*(revisions+1), float64(agents*revisions)/elapsed.Seconds(), allocated/uint64(agents*revisions))
}
