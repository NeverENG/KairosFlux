package semantic

import (
	"errors"
	"slices"
	"strconv"
	"testing"

	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/pagepool"
)

type pooledArchive struct {
	pageArchive
	h pagepool.Handle
}

func (a *pooledArchive) SemanticPages() pagepool.Handle { return a.h }

func TestSealedWorkingSet(t *testing.T) {
	a := &pooledArchive{pageArchive{}, pagepool.Handle{Pool: pagepool.New(1 << 20)}}
	m := KV()
	s := m.Survey("signals", 2)
	e := Endpoint{Family: Family{Source: "signals", Template: "*"}, Path: "value"}
	const n = 2000
	c := &column{counts: map[string]int{}, field: Field{Usable: n, Kinds: map[string]int{"string": n}}}
	for i := range n {
		c.counts[strconv.Itoa(i)] = 1
	}
	g := &familyStats{rows: n, columns: map[string]*column{e.Path: c}}
	s.groups = map[Family]*familyStats{e.Family: g}
	s.previous = &evidence.Snapshot{}
	s.index = newTokenIndex()
	ctx := t.Context()
	if err := s.index.populate(ctx, s.groups, s.domain, false); err != nil {
		t.Fatal(err)
	}
	save := func() string {
		t.Helper()
		id, err := s.Save(ctx, a)
		if err != nil {
			t.Fatal(err)
		}
		if !s.lazy || !c.tree.cold || len(c.counts) != 0 || len(s.index.queries) != 0 {
			t.Fatal("retained scratch pages")
		}
		return id
	}
	old := save()
	for _, k := range []string{"12", "new"} {
		if err := s.index.seed(ctx, s.groups, s.domain, k); err != nil {
			t.Fatal(err)
		}
	}
	c.setCount("12", 0)
	c.setCount("new", 1)
	g.sealed = ""
	next := save()
	tokens := []string{"12", "new", "12", "13", "14", "0", "0", "absent", "new", "999"}
	for _, id := range []string{old, next, old} {
		want := []int{1, 0, 1, 1, 1, 1, 1, 0, 0, 1}
		if id == next {
			want[0], want[1], want[2], want[8] = 0, 1, 0, 1
		}
		for range 2 {
			v, ok, err := m.TermCounts(ctx, a, id, "", e, tokens)
			if err != nil || !ok || !slices.Equal(v, want) {
				t.Fatal(v, err)
			}
			v[0] = 99
		}
	}
	if blockKey("v", []string{"a", "bc"}) == blockKey("v", []string{"ab", "c"}) {
		t.Fatal("unframed terms")
	}
	if _, _, err := m.TermCount(ctx, a, old, "wrong", e, "12"); !errors.Is(err, ErrCutMismatch) {
		t.Fatal(err)
	}
	other := &pooledArchive{pageArchive{}, pagepool.Handle{Pool: a.h.Pool, Scope: "other"}}
	if _, _, err := m.TermCount(ctx, other, old, "", e, "12"); !errors.Is(err, evidence.ErrEvidence) {
		t.Fatal(err)
	}
}
