package workplace_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"sync/atomic"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/semantic"
	"github.com/ChronoBrew/KairosFlux/workplace"
)

type gatedJournal struct {
	*kf.Engine
	gate func()
}

func (g gatedJournal) PutVersionedIf(k string, seq uint64, raw []byte, at int64, source string, schema uint32) (uint64, bool, error) {
	if source == "catalog" && seq == 1 {
		g.gate()
	}
	return g.Engine.PutVersionedIf(k, seq, raw, at, source, schema)
}

func TestCatalogWAL(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	idx, err := workplace.NewIndex(semantic.KV(), "samples")
	if err != nil {
		t.Fatal(err)
	}
	plan := workplace.Plan{CatalogName: "stream", Scope: evidence.Scope{Name: "live", Until: 10}, Domain: "samples", MinDistinct: 2, Limit: 32}
	const key = "series/1"
	if dir := os.Getenv("KF_CATALOG_CRASH_DIR"); dir != "" {
		db, err := kf.NewEmbedded(kf.Options{DataDir: dir, Projection: idx.Projection()})
		if err != nil {
			t.Fatal(err)
		}
		// Exit without Close after the second survey and graph reach the WAL,
		// immediately before their common pointer can be published.
		w, err := workplace.Create(ctx, gatedJournal{db, func() { os.Exit(73) }}, "test")
		if err != nil {
			t.Fatal(err)
		}
		src, err := w.Source(plan.Domain)
		if err != nil {
			t.Fatal(err)
		}
		write := func(seq uint64, value string) {
			if _, ok, err := src.PutVersionedIf(key, seq, []byte(value), 1, "probe", 1); err != nil || !ok {
				t.Fatal(err)
			}
		}
		write(0, "first")
		err = idx.Follow(ctx, w, plan, func(_ context.Context, u workplace.Update) error {
			if u.Generation != 1 {
				t.Fatal(u.Generation)
			}
			if _, err := w.CompactSemantic(ctx, workplace.Retention{}); err != nil {
				t.Fatal(err)
			}
			write(1, "second")
			return nil
		})
		t.Fatal("did not crash", err)
	}
	dir := t.TempDir()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCatalogWAL$", "-test.timeout=25s")
	cmd.Env = append(os.Environ(), "KF_CATALOG_CRASH_DIR="+dir)
	output, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 73 {
		t.Fatalf("%v %s", err, output)
	}
	db, err := kf.Open(kf.Options{DataDir: dir, Projection: idx.Projection()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// Both writers must reach the pointer CAS with the same expected head.
	ready := make(chan struct{})
	var attempts atomic.Int32
	w, err := workplace.Open(ctx, gatedJournal{db, func() {
		if attempts.Add(1) == 2 {
			close(ready)
		}
		select {
		case <-ready:
		case <-ctx.Done():
		}
	}}, "test")
	if err != nil {
		t.Fatal(err)
	}
	verify := func(seq uint64) {
		t.Helper()
		u, err := idx.OpenCatalog(ctx, w, plan)
		if err != nil || u.Generation != seq {
			t.Fatal(err, u.Generation)
		}
		pin, ok := u.Snapshot.Sources()[plan.Domain].Lookup(key)
		if !ok || pin.Seq != seq || u.Graph.SnapshotID() != u.Snapshot.ID() || u.Catalog.Snapshot != u.Snapshot.ID() {
			t.Fatal("mixed roots", pin)
		}
	}
	verify(1)
	recovered, err := w.CompactSemantic(ctx, workplace.Retention{})
	if err != nil || !recovered.Restored || recovered.Retired == 0 {
		t.Fatal("pre-CAS WAL tail", recovered, err)
	}
	verify(1)
	stop := errors.New("accepted")
	done := make(chan error, 2)
	for range 2 {
		go func() {
			done <- idx.Follow(ctx, w, plan, func(_ context.Context, u workplace.Update) error {
				if u.Generation != 2 || len(u.Delta.Changes) != 1 {
					return errors.New("unexpected generation")
				}
				return stop
			})
		}()
	}
	a, b := <-done, <-done
	if !(a == stop && b == workplace.ErrCatalogConflict || b == stop && a == workplace.ErrCatalogConflict) {
		t.Fatal(a, b)
	}
	verify(2)
	t.Log("WAL recovered 1, concurrent catch-up published 2 once")
}
