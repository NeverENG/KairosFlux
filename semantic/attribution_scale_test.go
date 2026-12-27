//go:build integration

package semantic_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/profile/attribution"
)

// Scale the number of independently consumed objects without enlarging
// the identity fixture. A single receipt affects exactly one subscription.
func TestAttributionFanout(t *testing.T) {
	f := newSubscriptions(t)
	ctx := t.Context()
	for _, objects := range []int{1, 16, 128} {
		t.Run(fmt.Sprintf("objects=%d", objects), func(t *testing.T) {
			queries := make(map[string]attribution.Query)
			var rules []dependency.Rule
			for alias, q := range f.queries {
				for i := range objects {
					if i != 0 {
						q.Object = fmt.Sprintf("item-%d", i)
					}
					name := alias + "/" + q.Object
					queries[name] = q
					rules = append(rules, dependency.Rule{ID: name, Revision: "1", Eval: func(_ context.Context, v *dependency.View) (dependency.Fields, error) {
						out := dependency.Fields{}
						for _, key := range []string{"state", "value", "proof"} {
							if data, ok := v.Projected(name, key); ok {
								out[key] = data
							}
						}
						return out, nil
					}})
				}
			}
			initial, err := attribution.Track(ctx, f.paid, f.verified, queries, rules...)
			if err != nil {
				t.Fatal(err)
			}
			empty, _, err := f.paid.Refresh(f.removed)
			if err != nil {
				t.Fatal(err)
			}
			without, err := attribution.Track(ctx, empty, f.verified, queries, rules...)
			if err != nil {
				t.Fatal(err)
			}
			const waves = 128
			var lat [waves]time.Duration
			var total time.Duration
			tr := initial
			for i := range waves {
				snapshot, oracle := f.paid.Snapshot(), initial
				if i%2 == 0 {
					snapshot, oracle = f.removed, without
				}
				start := time.Now()
				next, r, err := tr.Refresh(ctx, f.verified, snapshot)
				lat[i] = time.Since(start)
				total += lat[i]
				if err != nil {
					t.Fatal(err)
				}
				if r.Rechecked != 1 || len(r.Withdrawn) != 1 || r.Withdrawn["payer/0/book"] == "" || len(r.Dependencies.Steps) != 1 || r.Dependencies.Reused != len(rules)-1 {
					t.Fatal("unexpected propagation")
				}
				for alias := range queries {
					for _, field := range []string{"state", "value", "proof"} {
						want, ok := oracle.Graph().Get(alias, field)
						got, present := next.Graph().Get(alias, field)
						if !ok || !present || !slices.Equal(got, want) {
							t.Fatalf("wave %d mismatch %s/%s", i, alias, field)
						}
					}
				}
				tr = next
			}
			slices.Sort(lat[:])
			t.Logf("aliases=%d comparisons=%d refresh/s=%.2f p50=%v p95=%v p99=%v", len(queries), len(queries)*3*waves, waves/total.Seconds(), lat[63], lat[121], lat[126])
		})
	}
}
