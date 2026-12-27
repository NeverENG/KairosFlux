package selection

import (
	"fmt"
	"net/http"
	"net/http/httptest"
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

const profileKey = "profile/0500001"
const initialProfile = `{"owner":"M500001","region":"east"}`

type profileFixture struct {
	db, archive         *kf.Engine
	dbOpts, archiveOpts kf.Options
	srv                 *httptest.Server
	idx                 semantic.Index
	scope               evidence.Scope
	close               func()
}

func startProfiles(b *testing.B, count int) profileFixture {
	return startProfilesWithBudget(b, count, 0)
}
func startProfilesWithBudget(b *testing.B, count int, budget int64) profileFixture {
	b.Helper()
	idx, err := semantic.KV().Index("profiles")
	if err != nil {
		b.Fatal(err)
	}
	opts := kf.Options{DataDir: b.TempDir(), Projection: idx.Projection(), MemTableMaxInflightBytes: budget}
	metas, err := benchdata.Profiles(storage.Options{Dir: opts.DataDir, Projection: opts.Projection}, count)
	if err != nil {
		b.Fatal(err)
	}
	b.Logf("rows=%d tables=%d", count, len(metas))
	db, err := kf.NewEmbedded(opts)
	if err != nil {
		b.Fatal(err)
	}
	closeDB := sync.OnceFunc(func() {
		if err := db.Close(); err != nil {
			b.Error(err)
		}
	})
	b.Cleanup(closeDB)
	archiveOpts := kf.Options{DataDir: b.TempDir()}
	archive, err := kf.NewEmbedded(archiveOpts)
	if err != nil {
		b.Fatal(err)
	}
	closeArchive := sync.OnceFunc(func() {
		if err := archive.Close(); err != nil {
			b.Error(err)
		}
	})
	b.Cleanup(closeArchive)
	watch := profileWatch(b, idx, db)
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
	closeServer := sync.OnceFunc(srv.Close)
	b.Cleanup(closeServer)
	return profileFixture{
		db: db, archive: archive, dbOpts: opts, archiveOpts: archiveOpts,
		srv: srv, scope: scope, idx: idx,
		close: func() {
			closeServer()
			closeArchive()
			closeDB()
		},
	}
}

func profileWatch(b *testing.B, idx semantic.Index, db *kf.Engine) *semantic.Watch {
	b.Helper()
	watch, err := idx.Watch(db, semantic.Filter{Equal: map[string]string{"value/owner": "M500001", "value/region": "east"}})
	if err != nil {
		b.Fatal(err)
	}
	return watch
}

// One batch races 18 HTTP readers with a durable source write. The writer
// starts a 19th refresh after acknowledgement. No next write until all 19
// responses have been resolved and checked. Restart checks are untimed.
func BenchmarkMixedMillion(b *testing.B)    { benchmarkMixed(b, 1_000_000) }
func BenchmarkMixedTenMillion(b *testing.B) { benchmarkMixed(b, 10_000_000) }

func profilePayload(seq uint64) string {
	if seq == 1 {
		return initialProfile
	}
	return fmt.Sprintf(`{"owner":"M500001","region":"east","revision":%d}`, seq)
}

func verifyProfile(s *evidence.Snapshot, lo, hi uint64) error {
	view := s.Sources()["profiles"]
	pin, ok := view.Lookup(profileKey)
	if !ok || pin.Seq < lo || pin.Seq > hi || view.Complete() || len(view.Keys()) != 1 {
		return fmt.Errorf("unexpected pin %+v for [%d,%d]", pin, lo, hi)
	}
	body, err := s.Resolve(pin)
	if err != nil || string(body) != profilePayload(pin.Seq) {
		return fmt.Errorf("invalid payload for version %d: %q, %v", pin.Seq, body, err)
	}
	return nil
}

func benchmarkMixed(b *testing.B, count int) {
	f := startProfiles(b, count)
	// Keep the same transport settings even when running on the old kernel.
	tr := f.srv.Client().Transport.(*http.Transport).Clone()
	tr.MaxConnsPerHost, tr.MaxIdleConnsPerHost = 8, 8
	client := &http.Client{Transport: tr, Timeout: 30 * time.Second}
	defer client.CloseIdleConnections()
	read := func(lo, hi uint64) string {
		s, err := Refresh(b.Context(), client, f.srv.URL, f.archive, f.scope, "profiles")
		if err != nil {
			b.Error(err)
			return ""
		}
		if err := verifyProfile(s, lo, hi); err != nil {
			b.Error(err)
			return ""
		}
		return s.ID()
	}
	ids := []string{read(1, 1)}
	if b.Failed() {
		b.FailNow()
	}
	var committed atomic.Uint64
	committed.Store(1)
	var reads, writes, visible []time.Duration
	b.ReportAllocs()
	for b.Loop() {
		seq := committed.Load() + 1
		var overlap [18]time.Duration
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := range overlap {
			wg.Go(func() {
				<-start
				begin := time.Now()
				read(committed.Load(), seq)
				overlap[i] = time.Since(begin)
			})
		}
		close(start)
		begin := time.Now()
		got, err := f.db.PutVersioned(profileKey, []byte(profilePayload(seq)), int64(seq), "fixture", 1)
		ack := time.Now()
		if err != nil || got != seq {
			wg.Wait()
			b.Fatalf("write %d got %d %v", seq, got, err)
		}
		committed.Store(seq)
		id := read(seq, seq)
		end := time.Now()
		wg.Wait()
		if b.Failed() {
			b.FailNow()
		}
		ids = append(ids, id)
		reads = append(reads, overlap[:]...)
		writes = append(writes, ack.Sub(begin))
		visible = append(visible, end.Sub(ack))
	}
	for label, samples := range map[string][]time.Duration{"overlap": reads, "write": writes, "publish": visible} {
		slices.Sort(samples)
		for _, p := range []int{50, 95, 99} {
			b.ReportMetric(float64(samples[(len(samples)*p-1)/100])/1e6, fmt.Sprintf("%s-p%d-ms", label, p))
		}
	}
	b.ReportMetric(20*float64(b.N)/b.Elapsed().Seconds(), "ops/s")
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
	head, _, err := profileWatch(b, f.idx, db).Read(b.Context(), "selection")
	if err != nil || len(head.Refs) != 1 || head.Refs[0].Key != profileKey || head.Refs[0].Seq != committed.Load() {
		b.Fatalf("restart: wrong current selection %v %v", head.Refs, err)
	}
	for i, id := range ids {
		seq := uint64(i + 1)
		v, ok, err := db.GetVersion(profileKey, seq)
		if err != nil || !ok || string(v.Payload) != profilePayload(seq) {
			b.Fatalf("restart: lost version %d: %v", seq, err)
		}
		s, err := evidence.Open(b.Context(), archive, id)
		if err != nil {
			b.Fatal(err)
		}
		if err := verifyProfile(s, seq, seq); err != nil {
			b.Fatal(err)
		}
	}
	b.Logf("verified %d source versions and archived snapshots after reopen", len(ids))
}
