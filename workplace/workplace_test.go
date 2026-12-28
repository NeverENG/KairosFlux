package workplace_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/branch"
	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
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
