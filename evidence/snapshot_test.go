package evidence_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	kf "github.com/ChronoBrew/KairosFlux"
	. "github.com/ChronoBrew/KairosFlux/evidence"
)

type broken struct{ Reader }

func (b broken) GetVersion(key string, seq uint64) (Version, bool, error) {
	if strings.Contains(key, ":block:") {
		return Version{}, false, nil
	}
	return b.Reader.GetVersion(key, seq)
}

func TestOfflineCut(t *testing.T) {
	ctx := context.Background()
	open := func(dir string) *kf.Engine {
		db, err := kf.Open(kf.Options{DataDir: dir})
		if err != nil {
			t.Fatal(err)
		}
		return db
	}
	dir := t.TempDir()
	archive := open(dir)
	source := func(name, value string) Source {
		db := open(t.TempDir())
		payload := []byte(value)
		seq, err := db.PutVersioned("same", payload, 100, name, 1)
		if err != nil {
			t.Fatal(err)
		}
		return Source{Cut: Cut{Name: name, Position: "1", Complete: true, Refs: []Ref{Pin("same", seq, payload)}}, Reader: db}
	}
	a, b := source("a", "one"), source("b", "two")
	scope := Scope{"test", 0, 10}
	capture := func(src ...Source) *Snapshot {
		s, err := Capture(ctx, archive, scope, src...)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	old := capture(b, a)
	joined, err := Join(ctx, archive, capture(a), capture(b))
	if err != nil || joined.ID() != old.ID() {
		t.Fatal("joining independent cuts changed identity", err)
	}
	if capture(a, b).ID() != old.ID() {
		t.Fatal("order affected identity")
	}
	if _, err := Capture(ctx, archive, scope, a, a); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	bad := b
	bad.Reader = a.Reader
	if _, err := Capture(ctx, archive, scope, a, bad); !errors.Is(err, ErrEvidence) {
		t.Fatal(err)
	}
	stop, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := Capture(stop, archive, scope, a); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := old.Diff(capture(a)); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	seq, err := a.Reader.(*kf.Engine).PutVersioned("same", []byte("three"), 80, "a", 1)
	if err != nil {
		t.Fatal(err)
	}
	a.Refs[0] = Pin("same", seq, []byte("three"))
	a.Position = "2"
	b.Complete = false
	b.Refs = nil
	next := capture(a, b)
	d, err := old.Diff(next)
	if err != nil || !d.PositionChanged || !d.CoverageChanged || len(d.Changes) != 2 || d.Changes[0].After.Seq != 2 || d.Changes[1].After != (Ref{}) {
		t.Fatal(d, err)
	}
	calls := 0
	match := func(c Change) bool {
		if c != d.Changes[calls] {
			t.Fatal(c)
		}
		calls++
		return c.After.Seq == 0
	}
	if found, err := old.AnyChange(ctx, next, match); err != nil || !found || calls != 2 {
		t.Fatal(found, calls, err)
	}
	if found, err := old.AnyChange(stop, next, match); found || !errors.Is(err, context.Canceled) {
		t.Fatal(found, err)
	}
	if found, err := old.AnyChange(ctx, next, nil); found || !errors.Is(err, ErrInvalid) {
		t.Fatal(found, err)
	}
	meta := b
	meta.Complete = true
	meta.Position = "3"
	if found, err := next.AnyChange(ctx, capture(a, meta), func(Change) bool { return true }); found || err != nil {
		t.Fatal(found, err)
	}
	calls = 0
	first := func(Change) bool { calls++; return true }
	if found, err := old.AnyChange(ctx, next, first); err != nil || !found || calls != 1 {
		t.Fatal(found, calls, err)
	}
	// A match on source a must never hide a conflicting version on b.
	conflict := source("b", "different")
	defer conflict.Reader.(*kf.Engine).Close()
	calls = 0
	if found, err := old.AnyChange(ctx, capture(a, conflict), first); found || !errors.Is(err, ErrEvidence) || calls != 1 {
		t.Fatal(found, calls, err)
	}
	during, interrupt := context.WithCancel(ctx)
	defer interrupt()
	if found, err := old.AnyChange(during, next, func(Change) bool { interrupt(); return true }); found || !errors.Is(err, context.Canceled) {
		t.Fatal(found, err)
	}
	for _, db := range []*kf.Engine{a.Reader.(*kf.Engine), b.Reader.(*kf.Engine), archive} {
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
	archive = open(dir)
	defer archive.Close()
	if _, err := Open(ctx, broken{archive}, old.ID()); !errors.Is(err, ErrEvidence) {
		t.Fatal(err)
	}
	restored, err := Open(ctx, archive, old.ID())
	if err != nil {
		t.Fatal(err)
	}
	cuts := restored.Cuts()
	r := cuts[0].Refs[0]
	cuts[0].Refs[0] = Ref{}
	data, err := restored.Resolve(r)
	if err != nil || string(data) != "one" {
		t.Fatal(err)
	}
	data[0] = 'X'
	if data, err = restored.Resolve(r); err != nil || string(data) != "one" {
		t.Fatal(err)
	}
	r.Source = "b"
	if _, err := restored.Resolve(r); !errors.Is(err, ErrEvidence) {
		t.Fatal(err)
	}
}

func TestAdvanceRequiresNewPinsEvenForKnownContent(t *testing.T) {
	ctx := context.Background()
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	data := []byte("same")
	for i := 0; i < 2; i++ {
		if _, err := db.PutVersioned("k", data, 42, "source", 1); err != nil {
			t.Fatal(err)
		}
	}
	src := Source{Cut: Cut{Name: "a", Position: "1", Complete: true, Refs: []Ref{Pin("k", 1, data)}}, Reader: db}
	s, err := Capture(ctx, db, Scope{Name: "scope", Until: 100}, src)
	if err != nil {
		t.Fatal(err)
	}
	src.Reader = nil
	src.Position = "2"
	next, err := s.Advance(ctx, db, src)
	if err != nil || next.ID() == s.ID() {
		t.Fatal(err)
	}
	src.Refs[0] = Pin("k", 1, []byte("changed"))
	if _, err := next.Advance(ctx, db, src); !errors.Is(err, ErrEvidence) {
		t.Fatal(err)
	}
	src.Refs[0] = Pin("k", 2, data)
	if _, err := next.Advance(ctx, db, src); !errors.Is(err, ErrEvidence) {
		t.Fatal(err)
	}
	src.Reader = db
	revised, err := next.Advance(ctx, db, src)
	if err != nil {
		t.Fatal(err)
	}
	full, err := Capture(ctx, db, s.Scope(), src)
	if err != nil || revised.ID() != full.ID() {
		t.Fatal(err)
	}
}

func TestJoinCanonicalCuts(t *testing.T) {
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	scope := Scope{Name: "profile", Until: 10}
	a := Source{Cut: Cut{Name: "a", Position: "1", Complete: true}}
	b := Source{Cut: Cut{Name: "b", Position: "7"}}
	capture := func(scope Scope, sources ...Source) *Snapshot {
		t.Helper()
		s, err := Capture(t.Context(), db, scope, sources...)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	left, right := capture(scope, a), capture(scope, b)
	direct := capture(scope, a, b)
	joined, err := Join(t.Context(), db, right, left)
	if err != nil || joined.ID() != direct.ID() || joined.Complete() || !joined.Sources()["a"].Complete() {
		t.Fatal(joined, err)
	}
	other := capture(Scope{Name: "profile", Until: 11}, b)
	for _, parts := range [][]*Snapshot{nil, {nil}, {left, nil}, {left, left}, {left, other}, {left, new(Snapshot)}} {
		if got, err := Join(t.Context(), db, parts...); got != nil || !errors.Is(err, ErrInvalid) {
			t.Fatal(got, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got, err := Join(ctx, db, left, right); got != nil || !errors.Is(err, context.Canceled) {
		t.Fatal(got, err)
	}
}
