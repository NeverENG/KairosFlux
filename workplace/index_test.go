package workplace_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/semantic"
	"github.com/ChronoBrew/KairosFlux/storage"
	"github.com/ChronoBrew/KairosFlux/workplace"
)

func TestUnknownFamilies(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	model := semantic.KV()
	layout, err := workplace.NewIndex(model, "samples", "control")
	if err != nil {
		t.Fatal(err)
	}
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir(), Projection: layout.Projection()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	w, err := workplace.Create(ctx, db, "signals")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := layout.Bind(w, "absent"); err == nil {
		t.Fatal("undeclared source")
	}
	s, err := layout.Bind(w, "samples")
	if err != nil {
		t.Fatal(err)
	}
	sub, err := s.SubscribeAll(64)
	if err != nil {
		t.Fatal(err)
	}
	write := func(name, key string, seq uint64) {
		t.Helper()
		raw, err := w.Source(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok, err := raw.PutVersionedIf(key, seq, []byte(`{"value":17}`), 1, "probe", 1); !ok || err != nil {
			t.Fatal(err)
		}
	}
	for j := range 24 {
		write("samples", fmt.Sprintf("signal/%d", j), 0)
		write("control", fmt.Sprintf("signal/%d", j), 0)
	}
	var old *evidence.Snapshot
	calls := 0
	err = semantic.Observe(ctx, []semantic.Subscription{sub}, func(ctx context.Context, rows []evidence.Source) error {
		calls++
		cut := rows[0]
		if cut.Complete || len(cut.Refs) != 24*calls {
			t.Fatal("leaked rows", len(cut.Refs))
		}
		snap, err := w.Capture(ctx, evidence.Scope{Name: "analysis", Until: 10}, cut)
		if err != nil {
			return err
		}
		catalog, err := model.Discover(ctx, snap, "samples", 2)
		if err != nil {
			return err
		}
		if len(catalog.Entities) != calls {
			t.Fatal(catalog.Entities)
		}
		t.Logf("round=%d live=%d inferred=%d", calls, len(cut.Refs), len(catalog.Entities))
		if calls == 1 {
			old = snap
			write("control", "signal/0", 1)
			write("samples", "signal/0", 1)
			for j := range 24 {
				write("samples", fmt.Sprintf("trace:%d", j), 0)
			}
			return nil
		}
		delta, err := old.Diff(snap)
		if err != nil || len(delta.Changes) != 25 {
			t.Fatal(err, len(delta.Changes))
		}
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) || calls != 2 {
		t.Fatal(err, calls)
	}
	small, err := s.SubscribeAll(47)
	if err != nil {
		t.Fatal(err)
	}
	if err := semantic.Observe(t.Context(), []semantic.Subscription{small}, func(context.Context, []evidence.Source) error { return errors.New("partial result") }); !errors.Is(err, semantic.ErrRowLimit) {
		t.Fatal(err)
	}
}

func TestSharedIndexMerge(t *testing.T) {
	if testing.Short() {
		t.Skip("concurrent WAL and compaction")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	const spaces, rows = 16, 128
	layout, err := workplace.NewIndex(semantic.KV(), "metrics")
	if err != nil {
		t.Fatal(err)
	}
	opts := kf.Options{DataDir: t.TempDir(), Projection: layout.Projection(), MemTableMaxInflightBytes: 128 << 10}
	db, err := kf.NewEmbedded(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if db != nil {
			db.Close()
		}
	}()
	var sources [spaces]*workplace.IndexedSource
	bind := func(create bool) {
		for i := range spaces {
			open := workplace.Open
			if create {
				open = workplace.Create
			}
			w, err := open(ctx, db, fmt.Sprint(i))
			if err != nil {
				t.Fatal(err)
			}
			sources[i], err = layout.Bind(w, "metrics")
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	bind(true)
	filter := semantic.Filter{Template: "series/*", Equal: map[string]string{"value/state": "on"}}
	check := func(i, want int) storage.ProbeStats {
		t.Helper()
		src, stats, err := sources[i].Select(ctx, "read", filter)
		if err != nil || len(src.Refs) != want {
			t.Fatalf("space=%d rows=%d want=%d err=%v", i, len(src.Refs), want, err)
		}
		for _, pin := range src.Refs {
			if pin.Seq != 1 || pin.Source != "metrics" || pin.PayloadHash != evidence.Pin(pin.Key, 1, []byte(fmt.Sprintf(`{"state":"on","owner":%d}`, i))).PayloadHash {
				t.Fatal("foreign pin", i, pin)
			}
		}
		return stats
	}
	before := storage.ReadCompactionStats()
	start := time.Now()
	var wg sync.WaitGroup
	for i, s := range sources {
		wg.Go(func() {
			for j := range rows {
				key := fmt.Sprintf("series/%d", j)
				data := []byte(fmt.Sprintf(`{"state":"on","owner":%d}`, i))
				if _, ok, err := s.PutVersionedIf(key, 0, data, 1, "probe", 1); !ok || err != nil {
					t.Errorf("write %d %d %v", i, j, err)
					return
				}
			}
		})
	}
	wg.Wait()
	for i := range spaces {
		check(i, rows)
	}
	for j := range rows / 2 {
		if _, ok, err := sources[0].PutVersionedIf(fmt.Sprintf("series/%d", j), 1, []byte(`{"state":"off"}`), 2, "probe", 1); !ok || err != nil {
			t.Fatal(err)
		}
	}
	for storage.ReadCompactionStats().CompactionBytes == before.CompactionBytes {
		select {
		case <-ctx.Done():
			t.Fatal("no compaction")
		case <-time.After(10 * time.Millisecond):
		}
	}
	stats := check(0, rows/2)
	for i := 1; i < spaces; i++ {
		check(i, rows)
	}
	after := storage.ReadCompactionStats()
	t.Logf("spaces=%d writes=%d elapsed=%s flushBytes=%d mergeBytes=%d stats=%+v", spaces, spaces*rows+rows/2, time.Since(start), after.FlushBytes-before.FlushBytes, after.CompactionBytes-before.CompactionBytes, stats)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = kf.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	bind(false)
	check(0, rows/2)
	for i := 1; i < spaces; i++ {
		check(i, rows)
	}
}
