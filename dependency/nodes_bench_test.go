package dependency

import (
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/evidence"
)

// The same graph width with a single, scattered or fully subscribed update.
// Setup and the final verification of every rule are outside the timer.
func BenchmarkRuleFanout(b *testing.B) {
	const size = 8192
	ctx := b.Context()
	s, err := evidence.Capture(ctx, memory{}, evidence.Scope{Name: "test", Until: 1}, evidence.Source{Reader: memory{}, Cut: evidence.Cut{Name: "s", Position: "1"}})
	if err != nil {
		b.Fatal(err)
	}
	for _, width := range []int{1, 64, size} {
		b.Run(fmt.Sprintf("touched=%d", width), func(b *testing.B) {
			rules := make([]Rule, size)
			for i := range rules {
				alias := "stable"
				if i%(size/width) == 0 {
					alias = "changed"
				}
				rules[i] = rule(strconv.Itoa(i), func(v *View) string {
					data, _ := v.Projected(alias, "v")
					return string(data)
				})
			}
			g, err := Build(ctx, Input{Snapshot: s}, rules...)
			if err != nil {
				b.Fatal(err)
			}
			lat := make([]time.Duration, b.N)
			b.ResetTimer()
			for i := range b.N {
				update := ProjectionDelta{s.ID(), s.ID(), map[string]Fields{"changed": {"v": {byte(i)}}}}
				start := time.Now()
				next, r, err := g.Apply(ctx, s, update)
				lat[i] = time.Since(start)
				if err != nil || len(r.Steps) != width || r.Reused != size-width {
					b.Fatal("fanout", err)
				}
				g = next
			}
			b.StopTimer()
			for i := range rules {
				value, ok := g.Get(strconv.Itoa(i), "v")
				if !ok {
					b.Fatal(i)
				}
				if i%(size/width) == 0 {
					if len(value) != 1 || value[0] != byte(b.N-1) {
						b.Fatal(i, value)
					}
				} else if len(value) != 0 {
					b.Fatal(i, value)
				}
			}
			slices.Sort(lat)
			for _, q := range []int{50, 95, 99} {
				b.ReportMetric(float64(lat[(len(lat)*q-1)/100])/1e3, fmt.Sprintf("p%d-us", q))
			}
		})
	}
}
