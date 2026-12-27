package dependency

import (
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/evidence"
)

func BenchmarkPatchRoute(b *testing.B) {
	ctx := b.Context()
	s, err := evidence.Capture(ctx, memory{}, evidence.Scope{Name: "study", Until: 1}, evidence.Source{Reader: memory{}, Cut: evidence.Cut{Name: "s", Position: "1"}})
	if err != nil {
		b.Fatal(err)
	}
	for _, size := range []int{128, 8192, 32768} {
		for _, dynamic := range []bool{false, true} {
			b.Run(fmt.Sprintf("rules=%d/dynamic=%t", size, dynamic), func(b *testing.B) {
				rules := make([]Rule, size)
				for i := range rules {
					alias := strconv.Itoa(i)
					rules[i] = rule(alias, func(v *View) string {
						choose, _ := v.Projected(alias, "enabled")
						if i != 0 {
							return "keep"
						}
						k := "y"
						if dynamic && string(choose) == "x" {
							k = "x"
						}
						val, _ := v.Projected(k, "proof")
						return string(val)
					})
				}
				g, err := Build(ctx, Input{Snapshot: s}, rules...)
				if err != nil {
					b.Fatal(err)
				}
				lat := make([]time.Duration, b.N)
				b.ResetTimer()
				for i := range b.N {
					k := "x"
					if i%2 != 0 {
						k = "y"
					}
					change := ProjectionDelta{s.ID(), s.ID(), map[string]Fields{"0": {"enabled": []byte(k)}}}
					start := time.Now()
					next, r, err := g.Apply(ctx, s, change)
					lat[i] = time.Since(start)
					if err != nil || len(r.Steps) != 1 || len(r.Steps[0].Changed) != 0 || r.Reused != size-1 {
						b.Fatal(err)
					}
					g = next
				}
				b.StopTimer()
				want := "y"
				if dynamic && b.N%2 == 1 {
					want = "x"
				}
				for _, key := range []string{"x", "y"} {
					subs := g.Subscribers(Read{Projected, key, "proof"})
					if (key == want && (len(subs) != 1 || subs[0] != "0")) || (key != want && len(subs) != 0) {
						b.Fatal("wrong readers", key, subs)
					}
				}
				slices.Sort(lat)
				for _, q := range []int{50, 95, 99} {
					b.ReportMetric(float64(lat[(len(lat)*q-1)/100])/1e3, fmt.Sprintf("p%d-us", q))
				}
			})
		}
	}
}

// Change the witness followed by every rule, preserving all answers.
func BenchmarkSharedRoute(b *testing.B) {
	ctx := b.Context()
	s, err := evidence.Capture(ctx, memory{}, evidence.Scope{Name: "study", Until: 1}, evidence.Source{Reader: memory{}, Cut: evidence.Cut{Name: "s", Position: "1"}})
	if err != nil {
		b.Fatal(err)
	}
	for _, size := range []int{128, 2048} {
		b.Run(fmt.Sprintf("rules=%d", size), func(b *testing.B) {
			rules := make([]Rule, size)
			for i := range rules {
				rules[i] = rule(strconv.Itoa(i), func(v *View) string {
					choose, _ := v.Projected("all", "enabled")
					k := "y"
					if string(choose) == "x" {
						k = "x"
					}
					val, _ := v.Projected(k, "proof")
					return string(val)
				})
			}
			g, err := Build(ctx, Input{Snapshot: s}, rules...)
			if err != nil {
				b.Fatal(err)
			}
			lat := make([]time.Duration, b.N)
			b.ResetTimer()
			for i := range b.N {
				k, old := "x", "y"
				if i%2 != 0 {
					k, old = old, k
				}
				change := ProjectionDelta{s.ID(), s.ID(), map[string]Fields{"all": {"enabled": []byte(k)}}}
				start := time.Now()
				next, r, err := g.Apply(ctx, s, change)
				lat[i] = time.Since(start)
				if err != nil || len(r.Steps) != size || r.Reused != 0 {
					b.Fatal(err)
				}
				readers := next.Subscribers(Read{Projected, k, "proof"})
				if len(readers) != size || len(next.Subscribers(Read{Projected, old, "proof"})) != 0 {
					b.Fatal("stale routing")
				}
				for j, id := range readers {
					if id != rules[j].ID || len(r.Steps[j].Changed) != 0 {
						b.Fatal("bad membership or value", j)
					}
				}
				g = next
			}
			b.StopTimer()
			slices.Sort(lat)
			for _, q := range []int{50, 95, 99} {
				b.ReportMetric(float64(lat[(len(lat)*q-1)/100])/1e3, fmt.Sprintf("p%d-us", q))
			}
		})
	}
}
