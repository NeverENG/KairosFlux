package workplace_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/maintenance"
	"github.com/ChronoBrew/KairosFlux/semantic"
	"github.com/ChronoBrew/KairosFlux/workplace"
)

func TestCheckpointCatchup(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	idx, err := workplace.NewIndex(semantic.KV(), "signals", "targets")
	if err != nil {
		t.Fatal(err)
	}
	opts := kf.Options{DataDir: t.TempDir(), Projection: idx.Projection(), MemTableMaxInflightBytes: 64 << 10}
	db := &scanCounter{}
	db.Engine, err = kf.NewEmbedded(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if db.Engine != nil {
			db.Close()
		}
	}()
	w, err := workplace.Create(ctx, db, "lab")
	if err != nil {
		t.Fatal(err)
	}
	reopen := func() {
		t.Helper()
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		db.Engine, err = kf.Open(opts)
		if err != nil {
			t.Fatal(err)
		}
		w, err = workplace.Open(ctx, db, "lab")
		if err != nil {
			t.Fatal(err)
		}
		db.scans.Store(0)
	}
	plan := workplace.Plan{CatalogName: "lab", Domain: "signals", References: []string{"targets"}, Scope: evidence.Scope{Name: "all", Until: 100}, Limit: 1024, MinDistinct: 2}
	put := func(source, key, value string, n uint64) {
		t.Helper()
		s, err := w.Source(source)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok, err := s.PutVersionedIf(key, n, []byte(value), 1, "test", 1); err != nil || !ok {
			t.Fatal(err)
		}
	}
	var target string
	for i := range 300 {
		k := fmt.Sprintf("key/%d", i)
		if !belief.ValidationKey(k) {
			target = k
		}
		put("signals", k, fmt.Sprintf("token-%d", i), 0)
		put("targets", k, fmt.Sprintf("token-%d", i), 0)
	}
	stop := errors.New("accepted")
	publish := func(n uint64) error {
		return idx.Follow(ctx, w, plan, func(ctx context.Context, u workplace.Update) error {
			if u.Generation != n {
				return fmt.Errorf("generation %d", u.Generation)
			}
			oracle, err := semantic.KV().Discover(ctx, u.Snapshot, plan.Domain, 2)
			if err != nil || !reflect.DeepEqual(oracle, u.Catalog) {
				return fmt.Errorf("full discovery mismatch at %d: %v", n, err)
			}
			return stop
		})
	}
	if err := publish(1); err != stop {
		t.Fatal(err)
	}
	if _, err := w.CompactSemantic(ctx, workplace.Retention{}); err != nil {
		t.Fatal(err)
	}
	endpoint := semantic.Endpoint{Family: semantic.Family{Source: "signals", Template: "key/*"}, Path: "value"}
	for n := uint64(2); n <= 3; n++ {
		put("signals", target, fmt.Sprintf("revision-%d", n), n-1)
		if err := publish(n); err != stop {
			t.Fatal(err)
		}
		tokens := []string{fmt.Sprintf("revision-%d", n), "absent", "revision-2", "revision-3"}
		want := []int{1, 0, int(3 - n), int(n - 2)}
		var agents sync.WaitGroup
		for range 8 {
			agents.Go(func() {
				counts, gen, err := idx.ReadTermCounts(ctx, w, plan, endpoint, tokens)
				if err != nil || gen != n || !reflect.DeepEqual(counts, want) {
					t.Errorf("batch %v generation %d: %v", counts, gen, err)
				}
			})
		}
		agents.Wait()
		if st := db.SemanticBufferStats(); st.Hits == 0 || st.Resident > st.Budget {
			t.Fatal(st)
		}

	}
	reopen()
	if count, gen, err := idx.ReadTermCount(ctx, w, plan, endpoint, "revision-3"); err != nil || count != 1 || gen != 3 {
		t.Fatal(count, gen, err)
	}
	if st := db.SemanticBufferStats(); st.Loads == 0 || st.Resident > st.Budget {
		t.Fatal(st)
	}
	for pass := range 2 {
		r, err := w.CompactSemantic(ctx, workplace.Retention{})
		if err != nil || !r.Restored || db.scans.Load() != 0 || r.Retained != 1 || pass == 0 && r.Retired == 0 || pass == 1 && r.Edges != 0 {
			t.Fatal(r, err, db.scans.Load())
		}
		t.Logf("pass=%d restored=%t scans=%d edges=%d retired=%d", pass, r.Restored, db.scans.Load(), r.Edges, r.Retired)
		oracle, err := w.CompactSemantic(ctx, workplace.Retention{DryRun: true})
		if err != nil || oracle.Live != r.Live || oracle.Reclaimable != 0 {
			t.Fatal(oracle, err)
		}
		reopen()
	}
	port := maintenance.Open(db, "kf:workplace:v1:"+w.Info().ID+":")
	if err := port.Save("page/0", []byte("bad page")); err != nil {
		t.Fatal(err)
	}
	r, err := w.CompactSemantic(ctx, workplace.Retention{})
	if err != nil || r.Restored || db.scans.Load() != 3 || r.Retired != 0 {
		t.Fatal("unsafe fallback", r, err)
	}
	// Hold a real planning scan. Publication must finish before it resumes.
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	db.stalled = func() {
		once.Do(func() {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
			}
		})
	}
	result := make(chan error, 1)
	go func() {
		r, err := w.CompactSemantic(ctx, workplace.Retention{KeepLast: 2})
		if err == nil && (r.Retries != 1 || r.Retained != 2) {
			err = fmt.Errorf("stale plan %+v", r)
		}
		result <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	put("signals", target, "revision-4", 3)
	published := make(chan error, 1)
	go func() { published <- publish(4) }()
	select {
	case err := <-published:
		close(release)
		if err != stop {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		close(release)
		t.Fatal("publisher queued behind inventory")
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if u, err := idx.OpenCatalog(ctx, w, plan); err != nil || u.Generation != 4 {
		t.Fatal(err)
	}

	if _, _, err := idx.ReadTermCount(ctx, w, plan, endpoint, "revision-4"); err != nil {
		t.Fatal(err)
	}
	put("signals", target, "revision-5", 4)
	if err := publish(5); err != stop {
		t.Fatal(err)
	}
	if _, err := w.CompactSemantic(ctx, workplace.Retention{}); err != nil {
		t.Fatal(err)
	}
	if st := db.SemanticBufferStats(); st.Invalidated == 0 {
		t.Fatal(st)
	}
}
