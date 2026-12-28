package workplace_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/branch"
	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/semantic"
	"github.com/ChronoBrew/KairosFlux/storage"
	"github.com/ChronoBrew/KairosFlux/workplace"
)

func TestSemanticCompaction(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	idx, err := workplace.NewIndex(semantic.KV(), "samples")
	if err != nil {
		t.Fatal(err)
	}
	opts := kf.Options{DataDir: t.TempDir(), Projection: idx.Projection(), MemTableMaxInflightBytes: 32 << 10}
	before := storage.ReadCompactionStats()
	engine, err := kf.NewEmbedded(opts)
	if err != nil {
		t.Fatal(err)
	}
	db := &catalogStore{Engine: engine}
	defer func() {
		if db.Engine != nil {
			db.Close()
		}
	}()
	w, err := workplace.Create(ctx, db, "research")
	if err != nil {
		t.Fatal(err)
	}
	p := workplace.Plan{CatalogName: "signals", Domain: "samples", Scope: evidence.Scope{Name: "all", Until: 10}, Limit: 2048, MinDistinct: 2}
	src, err := w.Source(p.Domain)
	if err != nil {
		t.Fatal(err)
	}
	write := func(i int, n uint64, value int) {
		t.Helper()
		_, ok, err := src.PutVersionedIf(fmt.Sprintf("signal/%d", i), n, []byte(fmt.Sprintf(`{"ref":"n%d"}`, value)), 1, "test", 1)
		if err != nil || !ok {
			t.Fatal(err)
		}
	}
	for i := range 1024 {
		write(i, 0, i)
	}
	publish := func(n uint64) workplace.Update {
		t.Helper()
		var got workplace.Update
		done := errors.New("done")
		err := idx.Follow(ctx, w, p, func(_ context.Context, u workplace.Update) error { got = u; return done })
		if err != done || got.Generation != n {
			t.Fatal(err, got.Generation)
		}
		t.Logf("generation=%d changes=%d familyWrites=%d discoveryRows=%d", n, len(got.Delta.Changes), db.familyWrites.Load(), got.Catalog.Entities[0].Rows)
		return got
	}
	row := 0
	for belief.ValidationKey(fmt.Sprintf("signal/%d", row)) {
		row++
	}
	first := publish(1)
	projection, err := first.Catalog.Projection()
	if err != nil {
		t.Fatal(err)
	}
	_, err = branch.Create(ctx, w.Archive(), "experiment", "analyst", dependency.Input{Snapshot: first.Snapshot, Projections: []dependency.Projection{projection}})
	if err != nil {
		t.Fatal(err)
	}
	write(row, 1, 2000)
	second := publish(2)
	write(row, 2, 3000)
	third := publish(3)
	run := func(policy workplace.Retention) workplace.CompactionReport {
		t.Helper()
		r, err := w.CompactSemantic(ctx, policy)
		if err != nil {
			t.Fatal(err, r)
		}
		return r
	}
	for _, policy := range []workplace.Retention{{KeepLast: 2, DryRun: true}, {Snapshots: []string{second.Snapshot.ID()}, DryRun: true}} {
		if r := run(policy); r.Retained != 3 || r.Reclaimable != 0 {
			t.Fatal(r)
		}
	}
	preview := run(workplace.Retention{DryRun: true})
	if preview.Reclaimable < 3 || preview.Retired != 0 || preview.Retained != 2 || preview.BranchSnapshots != 1 {
		t.Fatal(preview)
	}
	db.hideSurvey = true
	if _, err := w.CompactSemantic(ctx, workplace.Retention{}); err == nil {
		t.Fatal("missing live root allowed sweep")
	}
	db.hideSurvey = false
	actual := run(workplace.Retention{})
	if actual.Retired != preview.Reclaimable || actual.RetiredBytes != preview.ReclaimableBytes {
		t.Fatal(actual)
	}
	t.Logf("rows=1024 sweep=%+v", actual)
	if r := run(workplace.Retention{}); r.Reclaimable != 0 {
		t.Fatal(r)
	}
	if u, err := idx.OpenCatalogGeneration(ctx, w, p, 1); err != nil || u.Snapshot.ID() != first.Snapshot.ID() {
		t.Fatal("branch lost generation", err)
	}
	if _, err := idx.OpenCatalogGeneration(ctx, w, p, 2); !errors.Is(err, workplace.ErrCatalogRetired) {
		t.Fatal(err)
	}
	if r := run(workplace.Retention{KeepLast: 3, DryRun: true}); r.Unavailable != 1 {
		t.Fatal(r)
	}
	write(row, 3, 2000) // reintroduce content from a retired family
	publish(4)
	write(row, 4, 4000)
	db.interrupt = true
	if err := idx.Follow(ctx, w, p, func(context.Context, workplace.Update) error { return nil }); !errors.Is(err, interrupted) {
		t.Fatal(err)
	}
	db.interrupt = false
	if r := run(workplace.Retention{KeepLast: 2}); r.Retired == 0 {
		t.Fatal("staged blocks leaked", r)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db.Engine, err = kf.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	w, err = workplace.Open(ctx, db, "research")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := branch.Open(ctx, w.Archive(), "experiment"); err != nil {
		t.Fatal(err)
	}
	if _, err := evidence.Open(ctx, w.Archive(), second.Snapshot.ID()); err != nil {
		t.Fatal(err)
	}
	u, err := idx.OpenCatalog(ctx, w, p)
	if err != nil || u.Generation != 4 {
		t.Fatal(err, u.Generation)
	}
	oracle, err := semantic.KV().Discover(ctx, u.Snapshot, p.Domain, p.MinDistinct)
	if err != nil || !reflect.DeepEqual(oracle, u.Catalog) {
		t.Fatal("discovery mismatch", err)
	}
	if r := run(workplace.Retention{Snapshots: []string{third.Snapshot.ID()}}); r.Retired != 0 {
		t.Fatal("resurrection", r)
	}
	publish(5)
	after := storage.ReadCompactionStats()
	t.Logf("flush=%d merge=%d", after.FlushBytes-before.FlushBytes, after.CompactionBytes-before.CompactionBytes)
	if after.CompactionBytes <= before.CompactionBytes {
		t.Fatal("no physical compaction")
	}
}

func TestCompactionPublicationBarrier(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	idx, err := workplace.NewIndex(semantic.KV(), "samples")
	if err != nil {
		t.Fatal(err)
	}
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir(), Projection: idx.Projection(), MemTableMaxInflightBytes: 32 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	staged, release := make(chan struct{}), make(chan struct{})
	w, err := workplace.Create(ctx, gatedJournal{db, func() {
		close(staged)
		select {
		case <-release:
		case <-ctx.Done():
		}
	}}, "research")
	if err != nil {
		t.Fatal(err)
	}
	other, err := workplace.Open(ctx, db, "research")
	if err != nil {
		t.Fatal(err)
	}
	src, err := w.Source("samples")
	if err != nil {
		t.Fatal(err)
	}
	plan := workplace.Plan{CatalogName: "signals", Domain: "samples", Scope: evidence.Scope{Name: "all", Until: 10}, Limit: 16, MinDistinct: 2}
	put := func(n uint64) error {
		_, ok, err := src.PutVersionedIf("series/1", n, []byte(fmt.Sprint(n)), 1, "test", 1)
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("source conflict")
		}
		return nil
	}
	if err := put(0); err != nil {
		t.Fatal(err)
	}
	stop := errors.New("published")
	published := make(chan error, 1)
	go func() {
		published <- idx.Follow(ctx, w, plan, func(_ context.Context, u workplace.Update) error {
			if u.Generation == 1 {
				return put(1)
			}
			return stop
		})
	}()
	select {
	case <-staged:
	case err := <-published:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	swept := make(chan error, 1)
	go func() { _, err := other.CompactSemantic(ctx, workplace.Retention{}); swept <- err }()
	select {
	case err := <-swept:
		close(release)
		t.Fatal("sweep crossed staged publication", err)
	case <-time.After(25 * time.Millisecond):
		close(release)
	}
	if err := <-published; err != stop {
		t.Fatal(err)
	}
	if err := <-swept; err != nil {
		t.Fatal(err)
	}
	if u, err := idx.OpenCatalog(ctx, other, plan); err != nil || u.Generation != 2 {
		t.Fatal(err)
	}
	// Force real L0 merges after registration. Writing inside the callback
	// also checks that observation does not hold the file or lifecycle lock.
	passes := 0
	err = other.FollowCompaction(ctx, workplace.Retention{}, func(r workplace.CompactionReport) error {
		passes++
		if r.Catalogs != 1 || r.Retained != 1 || r.Retired != 0 {
			return fmt.Errorf("unexpected inventory %+v", r)
		}
		if passes == 2 {
			return stop
		}
		for i := range 24 {
			if _, ok, err := db.PutVersionedIf(fmt.Sprintf("flush/%d", i), 0, make([]byte, 16<<10), 1, "test", 1); err != nil || !ok {
				return fmt.Errorf("flush write %v: %v", ok, err)
			}
		}
		return nil
	})
	if err != stop || passes != 2 {
		t.Fatal(err, passes)
	}
}
