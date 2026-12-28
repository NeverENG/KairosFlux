package workplace_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/semantic"
	"github.com/ChronoBrew/KairosFlux/storage"
	"github.com/ChronoBrew/KairosFlux/workplace"
)

var interrupted = errors.New("interrupt catalog publication")

type catalogStore struct {
	*kf.Engine
	interrupt      bool
	hideSurvey     bool
	familyWrites   atomic.Int64
	familyAttempts atomic.Int64
	views          atomic.Int64
	reads          atomic.Int64
}

func (d *catalogStore) PutVersionedIf(k string, seq uint64, raw []byte, at int64, source string, version uint32) (uint64, bool, error) {
	if d.interrupt && source == "catalog" {
		return 0, false, interrupted
	}
	n, ok, err := d.Engine.PutVersionedIf(k, seq, raw, at, source, version)
	if ok && source == "catalog-view" {
		d.views.Add(1)
	}
	if source == "semantic-survey" && strings.Contains(string(raw), `"Columns":`) {
		d.familyAttempts.Add(1)
		if ok {
			d.familyWrites.Add(1)
		}
	}
	return n, ok, err
}

func (d *catalogStore) GetVersion(key string, seq uint64) (evidence.Version, bool, error) {
	d.reads.Add(1)
	if d.hideSurvey && strings.Contains(key, "kf:survey:v1:") {
		return evidence.Version{}, false, nil
	}
	return d.Engine.GetVersion(key, seq)
}

func TestPersistentCatalog(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	var decode, eval atomic.Int64
	model := semantic.KV()
	original := model.Decode
	model.Decode = func(name, key string, value []byte) (string, map[string]semantic.Scalar, error) {
		decode.Add(1)
		return original(name, key, value)
	}
	layout, err := workplace.NewIndex(model, "samples", "sensors")
	if err != nil {
		t.Fatal(err)
	}
	// Recovery and background compaction may still tokenize physical rows.
	// Use an equivalent independent adapter to measure only catalog callbacks.
	physical, err := workplace.NewIndex(semantic.KV(), "samples", "sensors")
	if err != nil {
		t.Fatal(err)
	}
	opts := kf.Options{DataDir: t.TempDir(), Projection: physical.Projection(), MemTableMaxInflightBytes: 32 << 10}
	before := storage.ReadCompactionStats()
	db := &catalogStore{}
	db.Engine, err = kf.NewEmbedded(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if db.Engine != nil {
			db.Close()
		}
	}()
	w, err := workplace.Create(ctx, db, "signals")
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
		w, err = workplace.Open(ctx, db, "signals")
		if err != nil {
			t.Fatal(err)
		}
	}
	put := func(name, key, body string, seq uint64) {
		t.Helper()
		src, err := w.Source(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok, err := src.PutVersionedIf(key, seq, []byte(body), 1, "test", 1); err != nil || !ok {
			t.Fatal(err)
		}
	}
	relation := semantic.Relation{
		From: semantic.Endpoint{Family: semantic.Family{Source: "samples", Template: "signal/*"}, Path: "value/ref"},
		To:   semantic.Endpoint{Family: semantic.Family{Source: "sensors", Template: "unit:*"}, Path: "value/id"},
	}
	p := workplace.Plan{CatalogName: "instruments", Scope: evidence.Scope{Name: "window", Until: 50}, Domain: "samples", References: []string{"sensors"}, Limit: 512, MinDistinct: 2, Rules: []dependency.Rule{
		{ID: "linked", Revision: "1", Eval: func(_ context.Context, v *dependency.View) (dependency.Fields, error) {
			eval.Add(1)
			_, ok, err := semantic.ReadCandidate(v, relation)
			return dependency.Fields{"seen": []byte(fmt.Sprint(ok))}, err
		}},
		{ID: "schema", Revision: "1", Eval: func(_ context.Context, v *dependency.View) (dependency.Fields, error) {
			eval.Add(1)
			e, _, err := semantic.ReadEntity(v, relation.From.Family)
			return dependency.Fields{"size": []byte(fmt.Sprint(e.Rows))}, err
		}},
	}}
	if _, err := layout.OpenCatalog(ctx, w, p); !errors.Is(err, workplace.ErrNotFound) {
		t.Fatal(err)
	}
	for j := range 256 {
		put("samples", fmt.Sprintf("signal/%d", j), fmt.Sprintf(`{"ref":"n%d","value":%d}`, j%2, j), 0)
	}
	put("sensors", "unit:a", `{"id":"n0"}`, 0)
	put("sensors", "unit:b", `{"id":"other"}`, 0)
	once := func() (workplace.Update, error) {
		var got workplace.Update
		stop := errors.New("stop after commit")
		err := layout.Follow(ctx, w, p, func(_ context.Context, u workplace.Update) error { got = u; return stop })
		if err == stop {
			err = nil
		}
		return got, err
	}
	check := func(gen uint64, seen bool, runs int64) {
		t.Helper()
		eval.Store(0)
		u, err := once()
		if err != nil || u.Generation != gen || eval.Load() != runs {
			t.Fatal(gen, err, u.Generation, eval.Load())
		}
		value, _ := u.Graph.Get("linked", "seen")
		if string(value) != fmt.Sprint(seen) {
			t.Fatal(gen, string(value))
		}
		oracle, err := semantic.KV().Discover(ctx, u.Snapshot, p.Domain, p.MinDistinct)
		if err != nil || !reflect.DeepEqual(u.Catalog, oracle) {
			t.Fatal("catalog mismatch", err)
		}
		t.Logf("generation=%d seen=%v changes=%d evaluated=%d reused=%d", gen, seen, len(u.Delta.Changes), runs, u.Dependencies.Reused)
	}
	check(1, false, 2)
	if db.familyWrites.Load() != 2 {
		t.Fatal("initial blocks", db.familyWrites.Load())
	}
	put("sensors", "unit:b", `{"id":"n1"}`, 1)
	reopen()
	read := func(gen uint64) {
		t.Helper()
		decode.Store(0)
		eval.Store(0)
		browser := p
		browser.Rules = nil
		db.reads.Store(0)
		start := time.Now()
		view, version, err := layout.ReadCatalog(ctx, w, browser)
		peek := time.Since(start)
		if err != nil || version != gen || db.reads.Load() != 1 {
			t.Fatal(version, err, db.reads.Load())
		}
		db.reads.Store(0)
		start = time.Now()
		u, err := layout.OpenCatalog(ctx, w, p)
		elapsed := time.Since(start)
		if err != nil || u.Generation != gen || decode.Load() != 0 || eval.Load() != 0 {
			t.Fatal(err, u.Generation, decode.Load(), eval.Load())
		}
		if !reflect.DeepEqual(view, u.Catalog) {
			t.Fatal("inconsistent materialized catalog")
		}
		t.Logf("open generation=%d view=%v resume=%v resumeRecords=%d decode=0 eval=0", gen, peek, elapsed, db.reads.Load())
	}
	read(1)
	db.interrupt = true
	if u, err := once(); !errors.Is(err, interrupted) || u.Generation != 0 {
		t.Fatal("partial publication", err)
	}
	db.interrupt = false
	if db.familyWrites.Load() != 3 || db.familyAttempts.Load() != 3 {
		t.Fatal("unchanged family rewritten", db.familyWrites.Load(), db.familyAttempts.Load())
	}
	reopen()
	read(1)
	check(2, true, 1)
	if db.familyWrites.Load() != 3 {
		t.Fatal("retry failed to reuse staged blocks")
	}
	check(2, true, 0)
	put("sensors", "unit:b", `{"id":"n0"}`, 2)
	check(3, false, 1)
	reopen()
	read(3)
	put("sensors", "unit:b", `{"id":"n1"}`, 3)
	check(4, true, 1)
	blocks, views := db.familyAttempts.Load(), db.views.Load()
	put("sensors", "unit:b", `{"id":"n1"}`, 4)
	check(5, true, 0)
	if db.familyAttempts.Load() != blocks || db.views.Load() != views {
		t.Fatal("identical version rewrote catalog")
	}
	after := storage.ReadCompactionStats()
	t.Logf("flush=%d merge=%d", after.FlushBytes-before.FlushBytes, after.CompactionBytes-before.CompactionBytes)
	if after.CompactionBytes <= before.CompactionBytes {
		t.Fatal("expected compaction")
	}
	other, err := workplace.Create(ctx, db, "other")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := layout.OpenCatalog(ctx, other, p); !errors.Is(err, workplace.ErrNotFound) {
		t.Fatal(err)
	}
	wrong := p
	wrong.MinDistinct++
	if _, err := layout.OpenCatalog(ctx, w, wrong); !errors.Is(err, workplace.ErrCatalogContract) {
		t.Fatal(err)
	}
	wrong = p
	wrong.Rules = append([]dependency.Rule{}, p.Rules...)
	wrong.Rules[0].Revision = "2"
	if _, err := layout.OpenCatalog(ctx, w, wrong); !errors.Is(err, dependency.ErrInvalid) {
		t.Fatal(err)
	}
	db.hideSurvey = true
	if _, err := once(); !errors.Is(err, evidence.ErrEvidence) {
		t.Fatal("silent rebuild", err)
	}
}
