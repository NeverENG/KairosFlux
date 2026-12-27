package dependency

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"slices"
	"strconv"
	"testing"

	"github.com/ChronoBrew/KairosFlux/evidence"
)

type memory map[string]evidence.Version

func (m memory) GetVersion(key string, seq uint64) (evidence.Version, bool, error) {
	v, ok := m[key]
	return v, ok && v.Seq == seq, nil
}
func (m memory) PutVersionedIf(k string, n uint64, b []byte, _ int64, _ string, _ uint32) (uint64, bool, error) {
	if m[k].Seq != n {
		return 0, false, nil
	}
	m[k] = evidence.Version{LogicalKey: k, Seq: n + 1, Payload: b}
	return n + 1, true, nil
}
func (m memory) write(k, v string) { m.PutVersionedIf(k, m[k].Seq, []byte(v), 0, "", 0) }
func (m memory) input(t *testing.T, pos string, complete bool) Input {
	t.Helper()
	c := evidence.Cut{Name: "s", Position: pos, Complete: complete}
	for k, v := range m {
		c.Refs = append(c.Refs, evidence.Pin(k, v.Seq, v.Payload))
	}
	s, err := evidence.Capture(context.Background(), memory{}, evidence.Scope{Name: "x", Until: 10}, evidence.Source{Cut: c, Reader: m})
	if err != nil {
		t.Fatal(err)
	}
	return Input{Snapshot: s}
}

func rule(id string, f func(*View) string) Rule {
	return Rule{id, "1", func(ctx context.Context, v *View) (Fields, error) { return Fields{"v": []byte(f(v))}, nil }}
}
func choose(v *View) string {
	k, _ := v.Payload("s", "which")
	b, ok := v.Payload("s", string(k))
	if !ok {
		return "absent"
	}
	return string(b)
}
func read(v *View, id string) string { b, _ := v.Get(id, "v"); return string(b) }
func ran(t *testing.T, r Report, want ...string) {
	t.Helper()
	var got []string
	for _, step := range r.Steps {
		got = append(got, step.Rule)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("got %+v want %v", r, want)
	}
}

func TestDynamicReadsAndDiamond(t *testing.T) {
	ctx := context.Background()
	m := memory{}
	m.write("which", "a")
	m.write("a", "1")
	m.write("b", "1")
	rules := []Rule{
		rule("choose", choose),
		rule("left", func(v *View) string { return read(v, "choose") + "L" }),
		rule("right", func(v *View) string { return read(v, "choose") + "R" }),
		rule("join", func(v *View) string { return read(v, "left") + read(v, "right") }),
		rule("pin", func(v *View) string { r, _ := v.Pin("s", "b"); return fmt.Sprint(r.Seq) }),
		rule("members", func(v *View) string { return fmt.Sprint(v.Keys("s")) }),
		rule("coverage", func(v *View) string { return fmt.Sprint(v.Complete("s")) }),
		rule("position", func(v *View) string { return v.Position("s") }),
	}
	g, err := Build(ctx, m.input(t, "1", true), rules...)
	if err != nil {
		t.Fatal(err)
	}
	first := g
	advance := func(pos string, complete bool) Report {
		next, r, err := g.Refresh(ctx, m.input(t, pos, complete))
		if err != nil {
			t.Fatal(err)
		}
		g = next
		return r
	}
	m.write("which", "b")
	r := advance("1", true)
	ran(t, r, "choose")
	if len(r.Steps[0].Changed) != 0 || r.Reused != 7 {
		t.Fatal(r)
	}
	m.write("a", "2")
	ran(t, advance("1", true))
	m.write("b", "1")
	ran(t, advance("1", true), "pin")
	delete(m, "b")
	r = advance("1", true)
	ran(t, r, "choose", "left", "right", "join", "pin", "members")
	if len(r.Steps[3].Causes) != 2 {
		t.Fatal(r)
	}
	m["b"] = evidence.Version{LogicalKey: "b", Seq: 3, Payload: []byte{}}
	ran(t, advance("2", false), "choose", "left", "right", "join", "pin", "members", "coverage", "position")
	if b, _ := first.Get("join", "v"); string(b) != "1L1R" {
		t.Fatal(string(b))
	}
	if b, _ := g.Get("join", "v"); string(b) != "LR" {
		t.Fatal(string(b))
	}
	// The original branch must still use its own reverse index.
	branch, _, err := first.Refresh(ctx, m.input(t, "2", false))
	if err != nil {
		t.Fatal(err)
	}
	if b, _ := branch.Get("join", "v"); string(b) != "LR" {
		t.Fatal(string(b))
	}
}

func TestDifferentialRefresh(t *testing.T) {
	ctx := context.Background()
	m := memory{}
	m.write("which", "0")
	rules := []Rule{rule("choice", choose)}
	for i := range 20 {
		id := strconv.Itoa(i)
		rules = append(rules, rule(id, func(v *View) string {
			b, ok := v.Payload("s", id)
			if !ok {
				return read(v, "choice")
			}
			if i > 0 && string(b) == "0" {
				return read(v, strconv.Itoa(i-1))
			}
			return string(b)
		}))
	}
	g, err := Build(ctx, m.input(t, "1", true), rules...)
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(1701))
	for turn := range 300 {
		for range 4 {
			k := strconv.Itoa(rng.Intn(20))
			switch rng.Intn(6) {
			case 0:
				m.write("which", k)
			case 1:
				delete(m, k)
			default:
				m.write(k, strconv.Itoa(rng.Intn(3)))
			}
		}
		in := m.input(t, "1", true)
		g, _, err = g.Refresh(ctx, in)
		if err != nil {
			t.Fatal(turn, err)
		}
		full, err := Build(ctx, in, rules...)
		if err != nil || !reflect.DeepEqual(g.nodes, full.nodes) || !reflect.DeepEqual(g.subscribers, full.subscribers) {
			t.Fatal(turn, err)
		}
	}
}

func TestFailedRevisionIsAtomic(t *testing.T) {
	ctx := context.Background()
	m := memory{}
	m.write("which", "a")
	before := m.input(t, "1", true)
	cycle := rule("cycle", func(v *View) string { return read(v, "cycle") })
	if _, err := Build(ctx, before, cycle); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	fail := errors.New("unavailable")
	g, err := Build(ctx, before, rule("pick", choose), Rule{"guard", "1", func(ctx context.Context, v *View) (Fields, error) {
		if read(v, "pick") == "bad" {
			return nil, fail
		}
		return Fields{}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	m.write("a", "bad")
	if next, r, err := g.Refresh(ctx, m.input(t, "2", true)); !errors.Is(err, fail) || next != nil || len(r.Steps) != 0 {
		t.Fatal(err)
	}
	if b, _ := g.Get("pick", "v"); string(b) != "absent" {
		t.Fatal(b)
	}
	m.write("a", "good")
	next, r, err := g.Refresh(ctx, m.input(t, "3", true))
	if err != nil || next == nil {
		t.Fatal(err)
	}
	ran(t, r, "pick", "guard")
}

func TestFieldCutoffAndSourceIsolation(t *testing.T) {
	ctx := context.Background()
	m := memory{}
	m.write("x", "constant")
	other := memory{}
	other.write("x", "first")
	input := func() Input {
		sources := []evidence.Source{}
		for name, reader := range map[string]memory{"a": m, "b": other} {
			v := reader["x"]
			sources = append(sources, evidence.Source{Reader: reader, Cut: evidence.Cut{Name: name, Position: "1", Refs: []evidence.Ref{evidence.Pin("x", v.Seq, v.Payload)}}})
		}
		s, err := evidence.Capture(ctx, memory{}, evidence.Scope{Name: "x", Until: 10}, sources...)
		if err != nil {
			t.Fatal(err)
		}
		return Input{Snapshot: s}
	}
	g, err := Build(ctx, input(),
		Rule{"both", "1", func(ctx context.Context, v *View) (Fields, error) {
			a, _ := v.Payload("a", "x")
			b, _ := v.Payload("b", "x")
			return Fields{"a": a, "b": b}, nil
		}},
		rule("a", func(v *View) string { b, _ := v.Get("both", "a"); return string(b) }),
		rule("b", func(v *View) string { b, _ := v.Get("both", "b"); return string(b) }))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(g.Subscribers(Read{Output, "both", "b"}), []string{"b"}) {
		t.Fatal("wrong reverse index")
	}
	other.write("x", "second")
	_, r, err := g.Refresh(ctx, input())
	if err != nil {
		t.Fatal(err)
	}
	ran(t, r, "both", "b")
	if !slices.Equal(r.Steps[0].Causes, []Read{{Content, "b", "x"}}) || !slices.Equal(r.Steps[0].Changed, []string{"b"}) {
		t.Fatal(r)
	}
}

func TestObserveDecision(t *testing.T) {
	m := memory{}
	m.write("which", "absent")
	g, err := Build(context.Background(), m.input(t, "1", true), rule("a", choose))
	if err != nil {
		t.Fatal(err)
	}
	reads, err := g.Observe(func(v *View) error {
		v.Get("a", "v")
		v.Projected("notes", "missing")
		v.Get("a", "v")
		return nil
	})
	if err != nil || len(reads) != 2 || len(g.Subscribers(reads[0])) != 0 {
		t.Fatal(reads, err)
	}
	if _, err := g.Observe(func(v *View) error { v.Get("unknown", "v"); return nil }); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
}
