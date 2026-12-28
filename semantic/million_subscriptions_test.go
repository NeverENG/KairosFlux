//go:build integration

package semantic_test

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/profile"
	"github.com/ChronoBrew/KairosFlux/profile/attribution"
)

// One live tracker, a separate projection and value reader for each alias.
// This measures local invalidation, not network deliveries or journal writes.
func TestMillionSubscriptions(t *testing.T) {
	if os.Getenv("KF_MILLION_SUBSCRIPTIONS") != "1" {
		t.Skip("opt in to the million-rule memory test")
	}
	const n = 1_000_000
	f := newSubscriptions(t)
	queries := make(map[string]attribution.Query, n)
	rules := make([]dependency.Rule, n)
	for i := range n {
		q := f.queries[fmt.Sprintf("payer/%d", i%48)]
		if i >= 48 {
			q.Object = strconv.Itoa(i / 48)
		}
		alias := strconv.Itoa(i)
		queries[alias] = q
		rules[i] = dependency.Rule{ID: alias, Revision: "1", Eval: func(_ context.Context, v *dependency.View) (dependency.Fields, error) {
			value, ok := v.Projected(alias, "value")
			if !ok {
				return nil, dependency.ErrInvalid
			}
			return dependency.Fields{"answer": value}, nil
		}}
	}
	start := time.Now()
	tr, err := attribution.Track(t.Context(), f.paid, f.verified, queries, rules...)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("aliases=%d build=%v", n, time.Since(start))
	queries = nil
	rules = nil
	runtime.GC()
	audit := func(active bool) {
		t.Helper()
		for i := range n {
			want := profile.Unknown
			if i == 0 && active {
				want = profile.True
			}
			value, ok := tr.Graph().Get(strconv.Itoa(i), "answer")
			if !ok || string(value) != string(want) {
				t.Fatal(i, string(value), want)
			}
		}
	}
	audit(true)
	const waves = 128
	var samples [waves]time.Duration
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := range waves {
		snap := f.paid.Snapshot()
		if i%2 == 0 {
			snap = f.removed
		}
		start = time.Now()
		next, r, err := tr.Refresh(t.Context(), f.verified, snap)
		samples[i] = time.Since(start)
		if err != nil || r.Rechecked != 1 || r.Dependencies.Reused != n-1 || len(r.Dependencies.Steps) != 1 || r.Withdrawn["0"] == "" {
			t.Fatal(i, err, r.Rechecked, r.Dependencies.Reused)
		}
		tr = next
		got, ok := tr.Graph().Get("0", "answer")
		want := profile.True
		if i%2 == 0 {
			want = profile.Unknown
		}
		if !ok || string(got) != string(want) {
			t.Fatal(i, string(got))
		}
	}
	runtime.ReadMemStats(&after)
	audit(true)
	slices.Sort(samples[:])
	t.Logf("checked=%d p50=%v p95=%v p99=%v B/wave=%d allocs/wave=%d", 2*n+waves, samples[63], samples[121], samples[126], (after.TotalAlloc-before.TotalAlloc)/waves, (after.Mallocs-before.Mallocs)/waves)
}
