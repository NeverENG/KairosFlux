//go:build integration

package semantic_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/profile/attribution"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

// Hold the endpoint, event and rule definitions fixed. Only two assignments
// on the billing side change. Check against independent full builds per wave.
func TestBindingFanout(t *testing.T) {
	f := newSubscriptions(t)
	registry, ri := liveSource(t, "registry")
	billing, bi := liveSource(t, "billing")
	datasetIn(t, registry, "registry", "")
	datasetIn(t, billing, "billing", "")
	payer := ownership
	payer.Role = "payer"
	r, err := ri.Subscribe(registry, semantic.Filter{Template: "entry/*"}, 100)
	if err != nil {
		t.Fatal(err)
	}
	b, err := bi.Subscribe(billing, semantic.Filter{Template: "bill#*"}, 100)
	if err != nil {
		t.Fatal(err)
	}
	d := semantic.Discovery{}
	for _, s := range []semantic.Subscription{r, b} {
		d.Authorities = append(d.Authorities, semantic.Authority{Family: s, Role: payer, MinDistinct: 5, Budget: 4, Policy: belief.Policy{MinDiscovery: 5, MinValidation: 3}, PerBinding: true})
	}
	archive := (replayCase{Dir: t.TempDir()}).store(t, "studies", true)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var views []semantic.Ontology
	err = d.Follow(ctx, f.verified, f.paid.Snapshot(), archive, map[string]evidence.Archive{"billing": archive, "registry": archive}, func(_ context.Context, o semantic.Ontology, _ *evidence.Snapshot) error {
		views = append(views, o)
		if len(views) == 2 {
			cancel()
			return nil
		}
		for i := range 2 {
			if _, err := billing.PutVersioned(fmt.Sprintf("bill#%d", 800-i), []byte(fmt.Sprintf(`{"debit":"X%d","party":"M%d"}`, 899+i, i)), 2, "test", 1); err != nil {
				return err
			}
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) || len(views) != 2 {
		t.Fatal(err)
	}
	for _, objects := range []int{1, 128} {
		queries := map[string]attribution.Query{}
		for i := range 48 * objects {
			q := f.queries[fmt.Sprintf("payer/%d", i%48)]
			if i >= 48 {
				q.Object = fmt.Sprintf("item-%d", i/48)
			}
			queries[fmt.Sprintf("payer/%d", i)] = q
		}
		var calls int
		rules := objectRules(&calls, objects)
		var oracle []*attribution.Tracker
		for _, o := range views {
			tr, err := attribution.Track(t.Context(), f.paid, o, queries, rules...)
			if err != nil {
				t.Fatal(err)
			}
			oracle = append(oracle, tr)
		}
		const waves = 64
		tr := oracle[0]
		var lat []time.Duration
		var checked, ran int
		for i := range waves {
			side := (i + 1) % 2
			start := time.Now()
			next, report, err := tr.Refresh(t.Context(), views[side], nil)
			lat = append(lat, time.Since(start))
			if err != nil || len(report.Withdrawn) != 2*objects*(side) {
				t.Fatal(err, len(report.Withdrawn))
			}
			if report.Rechecked != 2*objects {
				t.Fatalf("wave %d rechecked %d aliases, want %d", i, report.Rechecked, 2*objects)
			}
			checked += report.Rechecked
			ran += len(report.Dependencies.Steps)
			for alias := range queries {
				for _, field := range []string{"state", "value", "proof"} {
					got, ok := next.Graph().Get(alias, field)
					want, exists := oracle[side].Graph().Get(alias, field)
					if ok != exists || !bytes.Equal(got, want) {
						t.Fatal(i, alias, field)
					}
				}
			}
			tr = next
		}
		slices.Sort(lat)
		t.Logf("aliases=%d comparisons=%d checked=%d evaluated=%d p50=%v p95=%v p99=%v", len(queries), len(queries)*3*waves, checked/waves, ran/waves, lat[31], lat[60], lat[63])
	}
}
