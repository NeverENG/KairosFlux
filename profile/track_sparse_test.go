package profile

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

func trackedFixture(t testing.TB, n int) (*Tracker, *evidence.Snapshot, *evidence.Snapshot) {
	t.Helper()
	ctx := t.Context()
	a := testArchive{}
	capture := func() *evidence.Snapshot {
		c := evidence.Cut{Name: "events", Position: "cut", Complete: true}
		for k, v := range a {
			c.Refs = append(c.Refs, Pin(k, v.Seq, v.Payload))
		}
		s, err := evidence.Capture(ctx, testArchive{}, evidence.Scope{Name: "test", Until: 10}, evidence.Source{Cut: c, Reader: a})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	groups := map[string]Group{}
	var rules []dependency.Rule
	for i := range n {
		name := strconv.Itoa(i)
		groups[name] = Group{Subject: name}
		rules = append(rules, dependency.Rule{ID: name, Revision: "1", Eval: func(_ context.Context, v *dependency.View) (dependency.Fields, error) {
			b, _ := v.Projected(name, "value")
			return dependency.Fields{"answer": b}, nil
		}})
	}
	groups["also"] = groups["0"]
	groups["other"] = groups["1"]
	a.set("a", groups["0"], 1, "A")
	missing := capture()
	a.set("b", groups["0"], 2, "B")
	paid := capture()
	x, err := Build(missing, flow, 1)
	if err != nil {
		t.Fatal(err)
	}
	tr, err := x.Track(ctx, groups, rules...)
	if err != nil {
		t.Fatal(err)
	}
	clear(groups)
	return tr, missing, paid
}

func TestSparseGroupSubscriptions(t *testing.T) {
	tr, missing, paid := trackedFixture(t, 256)
	for i := range 16 {
		snapshot, want := paid, True
		if i%2 != 0 {
			snapshot, want = missing, False
		}
		next, r, err := tr.Refresh(t.Context(), snapshot)
		if err != nil || len(r.Dependencies.Steps) != 1 || r.Dependencies.Reused != 255 {
			t.Fatal(err, r)
		}
		for _, name := range []string{"0", "also", "other"} {
			v, ok := next.Graph().Projected(name, "value")
			expected := want
			if name == "other" {
				expected = False
			}
			if !ok || string(v) != string(expected) {
				t.Fatalf("alias %s got %q", name, v)
			}
		}
		tr = next
	}
}

func BenchmarkSparseGroupSubscriptions(b *testing.B) {
	tr, missing, paid := trackedFixture(b, 8192)
	ctx := b.Context()
	lat := make([]time.Duration, b.N)
	b.ResetTimer()
	for i := range b.N {
		snapshot, want := paid, True
		if i%2 != 0 {
			snapshot, want = missing, False
		}
		start := time.Now()
		next, r, err := tr.Refresh(ctx, snapshot)
		lat[i] = time.Since(start)
		if err != nil || len(r.Dependencies.Steps) != 1 || r.Dependencies.Reused != 8191 {
			b.Fatal(err)
		}
		if v, _ := next.Graph().Get("0", "answer"); string(v) != string(want) {
			b.Fatal(string(v))
		}
		tr = next
	}
	b.StopTimer()
	slices.Sort(lat)
	for _, q := range []int{50, 95, 99} {
		b.ReportMetric(float64(lat[(len(lat)*q-1)/100])/1e3, fmt.Sprintf("p%d-us", q))
	}
}
