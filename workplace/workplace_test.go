package workplace_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/branch"
	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/evolution"
	"github.com/ChronoBrew/KairosFlux/workplace"
)

func TestCreate(t *testing.T) {
	ctx := t.Context()
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := workplace.Open(ctx, db, "research"); !errors.Is(err, workplace.ErrNotFound) {
		t.Fatal(err)
	}
	if _, err := workplace.Create(ctx, db, " "); !errors.Is(err, workplace.ErrInvalid) {
		t.Fatal(err)
	}
	if rows, err := workplace.List(ctx, db); err != nil || len(rows) != 0 {
		t.Fatal(rows, err)
	}
	const n = 8
	results := make(chan error, n)
	for i := range n {
		go func() {
			_, err := workplace.Create(ctx, db, fmt.Sprint(i%4))
			results <- err
		}()
	}
	var created int
	for range n {
		err := <-results
		if err == nil {
			created++
		} else if !errors.Is(err, workplace.ErrExists) {
			t.Fatal(err)
		}
	}
	rows, err := workplace.List(ctx, db)
	if err != nil || created != 4 || len(rows) != 4 {
		t.Fatal(created, rows, err)
	}
	for _, row := range rows {
		w, err := workplace.Open(ctx, db, row.Name)
		if err != nil || w.Info() != row {
			t.Fatal(row, err)
		}
	}
}

func TestIndependentBranches(t *testing.T) {
	ctx := t.Context()
	opts := kf.Options{DataDir: t.TempDir()}
	db, err := kf.NewEmbedded(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if db != nil {
			db.Close()
		}
	}()
	// Both workplaces import the exact same source, window and pins.
	raw := []byte("3")
	seq, err := db.PutVersioned("observation", raw, 1, "instrument", 1)
	if err != nil {
		t.Fatal(err)
	}
	src := evidence.Source{Reader: db, Cut: evidence.Cut{Name: "series", Position: "1", Refs: []evidence.Ref{evidence.Pin("observation", seq, raw)}}}
	local := evidence.Scope{Name: "sample", Until: 10}
	names := []string{"因子研究", "构建质量"}
	labels := []string{"momentum", "retry"}
	var snaps []*evidence.Snapshot
	var infos []workplace.Info
	rule := dependency.Rule{ID: "label", Revision: "1", Eval: func(_ context.Context, v *dependency.View) (dependency.Fields, error) {
		value, _ := v.Projected(branch.Space, "interpretation")
		return dependency.Fields{"value": value}, nil
	}}
	for i, name := range names {
		w, err := workplace.Create(ctx, db, name)
		if err != nil {
			t.Fatal(err)
		}
		infos = append(infos, w.Info())
		snap, err := w.Capture(ctx, local, src)
		if err != nil {
			t.Fatal(err)
		}
		snaps = append(snaps, snap)
		if i == 1 {
			if _, err := evidence.Open(ctx, w.Archive(), snaps[0].ID()); err == nil {
				t.Fatal("foreign snapshot opened")
			}
			if _, err := branch.Open(ctx, w.Archive(), "main", rule); err == nil {
				t.Fatal("foreign head opened")
			}
		}
		b, err := branch.Create(ctx, w.Archive(), "main", "owner", dependency.Input{Snapshot: snap}, rule)
		if err != nil {
			t.Fatal(err)
		}
		edit, err := b.Edit(ctx, "agent", func(*dependency.View) ([]branch.Edit, error) {
			return []branch.Edit{{Key: "interpretation", Value: []byte(labels[i])}}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := edit.Apply(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if snaps[0].ID() == snaps[1].ID() || snaps[0].Scope() == snaps[1].Scope() {
		t.Fatal("identical scopes")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = kf.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	for i, name := range names {
		w, err := workplace.Open(ctx, db, name)
		if err != nil || w.Info() != infos[i] {
			t.Fatal(name, err)
		}
		b, err := branch.Open(ctx, w.Archive(), "main", rule)
		if err != nil {
			t.Fatal(err)
		}
		if got, ok := b.Graph().Get("label", "value"); !ok || string(got) != labels[i] {
			t.Fatal(name, string(got))
		}
	}
}

func TestLocalEvolution(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	create := func(name string) *workplace.Workplace {
		w, err := workplace.Create(ctx, db, name)
		if err != nil {
			t.Fatal(err)
		}
		return w
	}
	source := func(w *workplace.Workplace, name string) workplace.Store {
		s, err := w.Source(name)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	a, b := create("one"), create("two")
	x, y, z := source(a, "metrics"), source(b, "metrics"), source(a, "logs")
	const key = "kf:branch:v1:head:main"
	put := func(s workplace.Store, seq uint64, value string) {
		n, ok, err := s.PutVersionedIf(key, seq, []byte(value), 1, "agent", 1)
		if err != nil || !ok || n != seq+1 {
			t.Fatal(n, ok, err)
		}
	}
	put(x, 0, "start")
	put(y, 0, "foreign")
	put(z, 0, "neighbor")
	if _, ok, err := a.Archive().CurrentVersion(key); ok || err != nil {
		t.Fatal("data reached archive", err)
	}
	snap, err := a.Capture(ctx, evidence.Scope{Name: "live", Until: 10}, evidence.Source{Cut: evidence.Cut{Name: "metrics", Position: "1", Refs: []evidence.Ref{evidence.Pin(key, 1, []byte("start"))}}})
	if err != nil {
		t.Fatal(err)
	}
	var count int
	input := evolution.Input{Store: x, Source: "metrics", Key: key}
	err = evolution.Follow(ctx, snap, a.Archive(), []evolution.Input{input}, func(ctx context.Context, s *evidence.Snapshot) error {
		count++
		pin, ok := s.Sources()["metrics"].Lookup(key)
		if !ok || pin.Seq != uint64(count) {
			t.Fatal(pin)
		}
		data, err := s.Resolve(pin)
		if err != nil {
			t.Fatal(err)
		}
		switch count {
		case 1:
			if string(data) != "start" {
				t.Fatal(string(data))
			}
			put(y, 1, "unrelated")
			put(x, 1, "revised")
		case 2:
			if string(data) != "revised" {
				t.Fatal(string(data))
			}
			cancel()
		default:
			t.Fatal(count)
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) || count != 2 {
		t.Fatal(count, err)
	}
}
