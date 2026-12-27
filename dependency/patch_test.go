package dependency

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"strconv"
	"sync"
	"testing"

	"github.com/ChronoBrew/KairosFlux/evidence"
)

func TestProjectionDeltaMatchesRefresh(t *testing.T) {
	ctx := t.Context()
	m, a := memory{}, memory{}
	m.write("route", "0")
	values := map[string]Fields{}
	var rules []Rule
	for i := range 257 {
		id := strconv.Itoa(i)
		values[id] = Fields{"a": []byte(id)}
		rules = append(rules, rule(id, func(v *View) string {
			field, ok := v.Projected(id, "a")
			if !ok {
				field, ok = v.Projected(id, "b")
			}
			return fmt.Sprintf("%t:%s", ok, field)
		}))
	}
	rules = append(rules, rule("choice", func(v *View) string {
		id, _ := v.Payload("s", "route")
		return read(v, string(id))
	}))
	in := m.input(t, "0", true)
	in.Projections = []Projection{{in.Snapshot.ID(), values}}
	g, err := Build(ctx, in, rules...)
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(1227))
	for i := range 128 {
		if i%3 == 0 {
			m.write("route", strconv.Itoa(rng.Intn(257)))
			in = m.input(t, strconv.Itoa(i), i%2 == 0)
		}
		updates := map[string]Fields{}
		for range 8 {
			id := strconv.Itoa(rng.Intn(257))
			switch rng.Intn(5) {
			case 0:
				updates[id] = nil
			case 1:
				updates[id] = Fields{}
			case 2:
				updates[id] = Fields{"a": {}}
			case 3:
				updates[id] = Fields{"b": {byte(i)}}
			default:
				updates[id] = Fields{"a": {byte(i)}, "b": nil}
			}
		}
		for id, f := range updates {
			if f == nil {
				delete(values, id)
			} else {
				values[id] = f
			}
		}
		in.Projections = []Projection{{in.Snapshot.ID(), values}}
		next, delta, err := g.Apply(ctx, in.Snapshot, ProjectionDelta{g.SnapshotID(), in.Snapshot.ID(), updates})
		if err != nil {
			t.Fatal(err)
		}
		full, r, err := g.Refresh(ctx, in)
		if err != nil || !reflect.DeepEqual(r, delta) || !reflect.DeepEqual(full.nodes, next.nodes) || !reflect.DeepEqual(full.subscribers, next.subscribers) {
			t.Fatalf("round %d diverged: %v", i, err)
		}
		if next.RuleSetID() != g.RuleSetID() {
			t.Fatal("data change altered the rule contract")
		}
		for alias := range updates {
			same := reflect.DeepEqual(g.facts.external.get(alias), full.facts.external.get(alias))
			if !next.SameProjection(full, alias) || g.SameProjection(next, alias) != same {
				t.Fatal("projection comparison", i, alias)
			}
		}
		if i%16 == 0 {
			id, err := next.Save(ctx, a)
			if err != nil {
				t.Fatal(err)
			}
			expected, err := full.Save(ctx, a)
			if err != nil || id != expected {
				t.Fatal("checkpoint differs", err)
			}
			next, err = Restore(ctx, a, id, in, rules...)
			if err != nil {
				t.Fatal(err)
			}
		}
		g = next
	}
}

func TestProjectionDeltaIsolation(t *testing.T) {
	ctx := t.Context()
	in := memory{}.input(t, "1", true)
	id := in.Snapshot.ID()
	g, err := Build(ctx, in, rule("answer", func(v *View) string { x, _ := v.Projected("a", "v"); return string(x) }))
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := range 64 {
		wg.Go(func() {
			b := []byte{byte(i)}
			patch := ProjectionDelta{id, id, map[string]Fields{"a": {"v": b}}}
			next, r, err := g.Apply(ctx, in.Snapshot, patch)
			if err != nil || len(r.Steps) != 1 {
				t.Error(err)
				return
			}
			b[0] = 255
			result, ok := next.Projected("a", "v")
			if !ok || len(result) != 1 || result[0] != byte(i) {
				t.Error("caller mutated branch")
				return
			}
			result[0] = 255
			check, _ := next.Projected("a", "v")
			if check[0] != byte(i) {
				t.Error("read aliases private bytes")
			}
		})
	}
	wg.Wait()
	if _, ok := g.Projected("a", "v"); ok {
		t.Fatal("mutated base")
	}
	for _, d := range []ProjectionDelta{
		{"old", id, nil}, {id, "stale", nil}, {id, id, map[string]Fields{"": nil}}, {id, id, map[string]Fields{"valid": {"": nil}}},
	} {
		if next, _, err := g.Apply(ctx, in.Snapshot, d); !errors.Is(err, ErrInvalid) || next != nil {
			t.Fatal("invalid patch published", err)
		}
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if next, _, err := g.Apply(canceled, in.Snapshot, ProjectionDelta{id, id, nil}); next != nil || !errors.Is(err, context.Canceled) {
		t.Fatal("canceled patch published", err)
	}
}

func TestProjectionDeltaAcrossSources(t *testing.T) {
	ctx := t.Context()
	a, b := memory{}, memory{}
	capture := func(pos string) *evidence.Snapshot {
		a.write("a", pos)
		b.write("b", pos)
		var sources []evidence.Source
		for _, name := range []string{"a", "b"} {
			db := a
			if name == "b" {
				db = b
			}
			pin := evidence.Pin(name, db[name].Seq, db[name].Payload)
			sources = append(sources, evidence.Source{Reader: db, Cut: evidence.Cut{Name: name, Position: pos, Refs: []evidence.Ref{pin}}})
		}
		s, err := evidence.Capture(ctx, memory{}, evidence.Scope{Name: "test", Until: 10}, sources...)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	s := capture("1")
	g, err := Build(ctx, Input{Snapshot: s}, rule("all", func(v *View) string {
		a, _ := v.Payload("a", "a")
		b, _ := v.Payload("b", "b")
		c, _ := v.Projected("c", "v")
		return string(a) + string(b) + string(c)
	}))
	if err != nil {
		t.Fatal(err)
	}
	s2 := capture("2")
	next, r, err := g.Apply(ctx, s2, ProjectionDelta{s.ID(), s2.ID(), map[string]Fields{"c": {"v": []byte("3")}}})
	if err != nil {
		t.Fatal(err)
	}
	ran(t, r, "all")
	if v, _ := next.Get("all", "v"); string(v) != "223" || len(r.Steps[0].Causes) != 3 {
		t.Fatal("mixed cut", r, string(v))
	}
	other := memory{}.input(t, "x", true).Snapshot
	if next, _, err := g.Apply(ctx, other, ProjectionDelta{s.ID(), other.ID(), nil}); next != nil || err == nil {
		t.Fatal("accepted incompatible scope")
	}
}
