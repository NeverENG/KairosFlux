package dependency

import (
	"slices"
	"strconv"
	"testing"
)

func TestRepeatedReadsAndCauses(t *testing.T) {
	for _, width := range []int{0, 1, 7, 8, 9, 513} {
		t.Run(strconv.Itoa(width), func(t *testing.T) {
			ctx := t.Context()
			in := memory{}.input(t, "1", true)
			fields := Fields{}
			var want []Read
			for i := range width {
				name := strconv.Itoa(i)
				fields[name] = []byte("present")
				want = append(want, Read{Projected, "payer", name})
			}
			slices.SortFunc(want, compare)
			// Exercise misses, hits and repeated reads on both sides of promotion.
			trace := func(v *View) string {
				for round := 0; round < 4; round++ {
					for i := width - 1; i >= 0; i-- {
						v.Projected("payer", strconv.Itoa(i))
					}
				}
				return "same"
			}
			rules := []Rule{rule("one", trace), rule("two", trace)}
			g, err := Build(ctx, in, rules...)
			if err != nil {
				t.Fatal(err)
			}
			observed, err := g.Observe(func(v *View) error { trace(v); return nil })
			if err != nil || !slices.Equal(observed, want) || !slices.Equal(g.Reads("one"), want) {
				t.Fatal("trace", err)
			}
			if width == 0 && (observed != nil || g.Reads("one") != nil) {
				t.Fatal("empty v1 trace should be nil")
			}
			in.Projections = []Projection{{g.SnapshotID(), map[string]Fields{"payer": fields}}}
			next, r, err := g.Refresh(ctx, in)
			if err != nil {
				t.Fatal(err)
			}
			if width == 0 {
				ran(t, r)
				return
			}
			ran(t, r, "one", "two")
			for _, step := range r.Steps {
				if !slices.Equal(step.Causes, want) || len(step.Changed) != 0 {
					t.Fatal(step)
				}
			}
			r.Steps[0].Causes[0] = Read{}
			observed[0] = Read{}
			if !slices.Equal(r.Steps[1].Causes, want) || !slices.Equal(next.Reads("one"), want) || !slices.Equal(g.Reads("one"), want) {
				t.Fatal("aliased trace")
			}
			a := memory{}
			id, err := next.Save(ctx, a)
			if err != nil {
				t.Fatal(err)
			}
			restored, err := Restore(ctx, a, id, in, rules...)
			if err != nil || !slices.Equal(restored.Reads("one"), want) {
				t.Fatal("restore", err)
			}
			_, r, err = restored.Apply(ctx, in.Snapshot, ProjectionDelta{g.SnapshotID(), g.SnapshotID(), map[string]Fields{"payer": nil}})
			if err != nil {
				t.Fatal(err)
			}
			ran(t, r, "one", "two")
			for _, step := range r.Steps {
				if !slices.Equal(step.Causes, want) {
					t.Fatal("withdrawal", step)
				}
			}
		})
	}
}
