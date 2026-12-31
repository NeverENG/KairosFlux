package workplace_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/evolution"
	"github.com/ChronoBrew/KairosFlux/semantic"
	"github.com/ChronoBrew/KairosFlux/workplace"
)

func TestObserveCatalogRevision(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	index, err := workplace.NewIndex(semantic.KV(), "facts")
	if err != nil {
		t.Fatal(err)
	}
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir(), Projection: index.Projection()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	w, err := workplace.Create(ctx, db, "observations")
	if err != nil {
		t.Fatal(err)
	}
	src, err := w.Source("facts")
	if err != nil {
		t.Fatal(err)
	}
	write := func(seq uint64, value string) error {
		_, ok, err := src.PutVersionedIf("sample", seq, []byte(value), 1, "instrument", 1)
		if err == nil && !ok {
			return errors.New("write conflict")
		}
		return err
	}
	if err := write(0, `{"ok":true}`); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	check := dependency.Rule{ID: "check", Revision: "1", Eval: func(_ context.Context, v *dependency.View) (dependency.Fields, error) {
		calls.Add(1)
		raw, _ := v.Payload("facts", "sample")
		state := "unknown"
		if string(raw) == `{"ok":true}` {
			state = "supported"
		}
		if string(raw) == `{"ok":false}` {
			state = "contradicted"
		}
		return dependency.Fields{"state": []byte(state)}, nil
	}}
	plan := workplace.Plan{CatalogName: "observations", Domain: "facts", Scope: evidence.Scope{Name: "local", Until: 2}, Limit: 10, MinDistinct: 2, Rules: []dependency.Rule{check}}
	stop := errors.New("done")
	done := make(chan error, 1)
	go func() {
		done <- index.Follow(ctx, w, plan, func(_ context.Context, u workplace.Update) error {
			if u.Generation == 2 {
				return stop
			}
			return nil
		})
	}()
	seen := uint64(0)
	err = index.ObserveCatalog(ctx, w, plan, func(_ context.Context, u workplace.Update) error {
		seen++
		if u.Generation != seen {
			return errors.New("unexpected generation")
		}
		state, _ := u.Graph.Get("check", "state")
		if seen == 1 && string(state) == "supported" {
			return write(1, `{"ok":false}`)
		}
		if seen == 2 && string(state) == "contradicted" {
			return stop
		}
		return errors.New("unexpected state")
	})
	cancel()
	pub := <-done
	if !errors.Is(err, stop) || !errors.Is(pub, stop) || seen != 2 || calls.Load() != 2 {
		t.Fatal(err, pub, seen, calls.Load())
	}

	// Replay the same notification twice against the retained head.
	noisy := &repeatedHead{Engine: db, stop: stop}
	ctx2, cancel2 := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel2()
	other, err := workplace.Open(ctx2, noisy, "observations")
	if err != nil {
		t.Fatal(err)
	}
	deliveries := 0
	err = index.ObserveCatalog(ctx2, other, plan, func(_ context.Context, u workplace.Update) error {
		deliveries++
		if u.Generation != 2 {
			t.Fatal(u.Generation)
		}
		return nil
	})
	if !errors.Is(err, stop) || deliveries != 1 || noisy.reads != 3 || calls.Load() != 2 {
		t.Fatal(err, deliveries, noisy.reads, calls.Load())
	}
}

type repeatedHead struct {
	*kf.Engine
	key    string
	signal *evolution.Signal
	reads  int
	stop   error
}

func (d *repeatedHead) WatchVersion(key string, s *evolution.Signal) func() {
	d.key, d.signal = key, s
	return func() { d.signal = nil }
}

func (d *repeatedHead) CurrentVersion(key string) (kf.Version, bool, error) {
	if d.signal != nil && key == d.key {
		d.reads++
		if d.reads == 3 {
			return kf.Version{}, false, d.stop
		}
		d.signal.Notify()
	}
	return d.Engine.CurrentVersion(key)
}
