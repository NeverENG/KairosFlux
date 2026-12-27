package dependency

import (
	"context"
	"errors"
	"testing"
)

func TestCheckpointRestoresEdgesWithoutEval(t *testing.T) {
	ctx := context.Background()
	m, a := memory{}, memory{}
	in := m.input(t, "1", true)
	p := Projection{in.Snapshot.ID(), map[string]Fields{"p": {"x": {42}}}}
	in.Projections = []Projection{p}
	calls := 0
	rules := []Rule{rule("read", func(v *View) string {
		calls++
		b, _ := v.Projected("p", "x")
		return string(b)
	}), rule("copy", func(v *View) string { return read(v, "read") })}
	g, err := Build(ctx, in, rules...)
	if err != nil {
		t.Fatal(err)
	}
	id, err := g.Save(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	restored, err := Restore(ctx, a, id, in, rules...)
	if err != nil || calls != 1 {
		t.Fatal(err, calls)
	}
	b, _ := restored.Get("read", "v")
	b[0] = 0
	p.Values["p"]["x"][0] = 43
	if _, err := Restore(ctx, a, id, in, rules...); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	next, r, err := restored.Refresh(ctx, in)
	if err != nil || calls != 2 {
		t.Fatal(err, calls)
	}
	ran(t, r, "read", "copy")
	if b, _ := next.Get("copy", "v"); b[0] != 43 {
		t.Fatal(b)
	}
	if b, _ := restored.Get("read", "v"); b[0] != 42 {
		t.Fatal(b)
	}
	p.Values["p"]["x"][0] = 42
	rules[0].Revision = "2"
	if _, err := Restore(ctx, a, id, in, rules...); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	rules[0].Revision = "1"
	a[prefix+id].Payload[0] ^= 1
	if _, err := Restore(ctx, a, id, in, rules...); err == nil {
		t.Fatal("accepted corrupt checkpoint")
	}
}
