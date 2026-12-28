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
	"github.com/ChronoBrew/KairosFlux/dependency"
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
	entityRule := func(template string) dependency.Rule {
		return dependency.Rule{ID: template, Revision: "1", Eval: func(_ context.Context, v *dependency.View) (dependency.Fields, error) {
			_, ok, err := semantic.ReadEntity(v, semantic.Family{Source: "samples", Template: template})
			return dependency.Fields{"seen": []byte(fmt.Sprint(ok))}, err
		}}
	}
	plan := workplace.Plan{Scope: evidence.Scope{Name: "analysis", Until: 10}, Domain: "samples", MinDistinct: 2, Limit: 64, Rules: []dependency.Rule{
		entityRule("signal/*"), entityRule("trace:*"),
		{ID: "version", Revision: "1", Eval: func(_ context.Context, v *dependency.View) (dependency.Fields, error) {
			pin, _ := v.Pin("samples", "signal/0")
			return dependency.Fields{"revision": []byte(fmt.Sprint(pin.Seq))}, nil
		}},
		{ID: "downstream", Revision: "1", Eval: func(_ context.Context, v *dependency.View) (dependency.Fields, error) {
			b, _ := v.Get("trace:*", "seen")
			return dependency.Fields{"ready": b}, nil
		}},
	}}
	calls := 0
	err = layout.Follow(ctx, w, plan, func(ctx context.Context, u workplace.Update) error {
		calls++
		cut := u.Snapshot.Sources()["samples"]
		if cut.Complete() || len(cut.Keys()) != 24*calls {
			t.Fatal("leaked rows", len(cut.Keys()))
		}
		if len(u.Catalog.Entities) != calls {
			t.Fatal(u.Catalog.Entities)
		}
		if got, _ := u.Graph.Get("downstream", "ready"); string(got) != fmt.Sprint(calls == 2) {
			t.Fatal(string(got))
		}
		t.Logf("round=%d live=%d inferred=%d changes=%d refreshed=%d reused=%d", calls, len(cut.Keys()), len(u.Catalog.Entities), len(u.Delta.Changes), len(u.Dependencies.Steps), u.Dependencies.Reused)
		if calls == 1 {
			write("control", "signal/0", 1)
			write("samples", "signal/0", 1)
			for j := range 24 {
				write("samples", fmt.Sprintf("trace:%d", j), 0)
			}
			return nil
		}
		if len(u.Delta.Changes) != 25 || u.Dependencies.Reused != 1 || len(u.Dependencies.Steps) != 3 {
			t.Fatal(u.Dependencies)
		}
		if got, _ := u.Graph.Get("version", "revision"); string(got) != "2" {
			t.Fatal(string(got))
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

func TestRelationWithdrawal(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	model := semantic.KV()
	layout, err := workplace.NewIndex(model, "measurements", "devices")
	if err != nil {
		t.Fatal(err)
	}
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir(), Projection: layout.Projection()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	w, err := workplace.Create(ctx, db, "telemetry")
	if err != nil {
		t.Fatal(err)
	}
	write := func(name, key, body string, seq uint64) {
		t.Helper()
		s, err := w.Source(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok, err := s.PutVersionedIf(key, seq, []byte(body), 1, "test", 1); err != nil || !ok {
			t.Fatal(key, err)
		}
	}
	for i := range 40 {
		write("measurements", fmt.Sprintf("sample/%d", i), fmt.Sprintf(`{"ref":"node-%d"}`, i%2), 0)
	}
	write("devices", "unit:1", `{"id":"node-0"}`, 0)
	write("devices", "unit:2", `{"id":"node-1"}`, 0)
	relation := semantic.Relation{
		From: semantic.Endpoint{Family: semantic.Family{Source: "measurements", Template: "sample/*"}, Path: "value/ref"},
		To:   semantic.Endpoint{Family: semantic.Family{Source: "devices", Template: "unit:*"}, Path: "value/id"},
	}
	plan := workplace.Plan{Scope: evidence.Scope{Name: "local", Until: 2}, Domain: "measurements", References: []string{"devices"}, MinDistinct: 2, Limit: 64, Rules: []dependency.Rule{
		{ID: "candidate", Revision: "1", Eval: func(_ context.Context, v *dependency.View) (dependency.Fields, error) {
			_, ok, err := semantic.ReadCandidate(v, relation)
			return dependency.Fields{"exists": []byte(fmt.Sprint(ok))}, err
		}},
		{ID: "stable", Revision: "1", Eval: func(_ context.Context, v *dependency.View) (dependency.Fields, error) {
			_, ok, err := semantic.ReadEntity(v, relation.From.Family)
			return dependency.Fields{"exists": []byte(fmt.Sprint(ok))}, err
		}},
	}}
	n := 0
	err = layout.Follow(ctx, w, plan, func(ctx context.Context, u workplace.Update) error {
		n++
		oracle, err := model.Discover(ctx, u.Snapshot, plan.Domain, plan.MinDistinct)
		if err != nil || !reflect.DeepEqual(oracle, u.Catalog) {
			t.Fatal("incremental catalog differs", err)
		}
		got, _ := u.Graph.Get("candidate", "exists")
		t.Logf("round=%d candidate=%s reevaluated=%d reused=%d", n, got, len(u.Dependencies.Steps), u.Dependencies.Reused)
		if string(got) != fmt.Sprint(n != 2) {
			t.Fatal(n, string(got))
		}
		if n > 1 && (len(u.Dependencies.Steps) != 1 || u.Dependencies.Steps[0].Rule != "candidate" || u.Dependencies.Reused != 1) {
			t.Fatal(u.Dependencies)
		}
		switch n {
		case 1:
			write("devices", "unit:2", `{"id":"node-0","changed":true}`, 1)
		case 2:
			write("devices", "unit:2", `{"id":"node-1"}`, 2)
		case 3:
			cancel()
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) || n != 3 {
		t.Fatal(n, err)
	}
}
