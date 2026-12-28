package workplace_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/semantic"
	"github.com/ChronoBrew/KairosFlux/workplace"
)

// Inject a fixed inventory delay to isolate the publication barrier from
// data volume. This is not a throughput benchmark.
func TestPublicationDuringInventory(t *testing.T) {
	if os.Getenv("KF_PUBLICATION_PROBE") == "" {
		t.Skip("set KF_PUBLICATION_PROBE=1")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	idx, err := workplace.NewIndex(semantic.KV(), "signals")
	if err != nil {
		t.Fatal(err)
	}
	engine, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir(), Projection: idx.Projection()})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	db := &scanCounter{Engine: engine}
	w, err := workplace.Create(ctx, db, "probe")
	if err != nil {
		t.Fatal(err)
	}
	plan := workplace.Plan{CatalogName: "probe", Domain: "signals", Scope: evidence.Scope{Name: "all", Until: 10}, MinDistinct: 2, Limit: 10}
	src, err := w.Source(plan.Domain)
	if err != nil {
		t.Fatal(err)
	}
	stop := errors.New("done")
	for n := range 5 {
		if _, ok, err := src.PutVersionedIf("signal/1", uint64(n), []byte(fmt.Sprint(n)), 1, "test", 1); err != nil || !ok {
			t.Fatal(n, err)
		}
		done := make(chan error, 1)
		if n >= 2 {
			entered := make(chan struct{})
			var once sync.Once
			db.stalled = func() { once.Do(func() { close(entered); time.Sleep(100 * time.Millisecond) }) }
			go func() { _, err := w.CompactSemantic(ctx, workplace.Retention{DryRun: true}); done <- err }()
			select {
			case <-entered:
			case err := <-done:
				t.Fatal("no scan", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
		start := time.Now()
		err = idx.Follow(ctx, w, plan, func(_ context.Context, u workplace.Update) error {
			if u.Generation != uint64(n+1) {
				return fmt.Errorf("unexpected generation %d", u.Generation)
			}
			return stop
		})
		elapsed := time.Since(start)
		if err != stop {
			t.Fatal(err)
		}
		if n == 0 {
			if _, err := w.CompactSemantic(ctx, workplace.Retention{}); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if n >= 2 {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		t.Logf("generation=%d delayed=%t publish=%s", n+1, n >= 2, elapsed)
	}
}
