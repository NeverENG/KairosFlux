package semantic_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/profile"
	"github.com/ChronoBrew/KairosFlux/profile/attribution"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

// Stop after an unacknowledged withdrawal. A fresh process must see it
// before the subsequent restoration, even though versions 1 and 3 match.
func (r replayCase) interrupt(t *testing.T, in replayInputs) {
	ctx := t.Context()
	var calls int
	b := attribution.Bindings{Model: semantic.KV(), Definition: paymentDefinition(t, &calls), Base: in.pins, Events: in.pins, Studies: in.studies}
	rules := replayRules(&calls)
	restore := func(id string) *attribution.Tracker {
		tr, err := attribution.Restore(ctx, in.archive, id, b, rules...)
		if err != nil {
			t.Fatal(err)
		}
		return tr
	}
	current, pending := restore(r.Paid), restore(r.Pending)
	f := attribution.Feed{Store: in.archive.(*kf.Engine), Name: "billing/payer"}
	if n, id, err := f.Head(ctx); n != 0 || id != "" || err != nil {
		t.Fatal(n, id, err)
	}
	for i, tr := range []*attribution.Tracker{current, pending, current} {
		if ok, err := f.Publish(ctx, uint64(i), tr); err != nil || !ok {
			t.Fatal(i, ok, err)
		}
	}
	if ok, err := f.Publish(ctx, 1, pending); err != nil || ok {
		t.Fatal("stale publisher", ok, err)
	}
	if n, id, err := f.Head(ctx); n != 3 || id != r.Paid || err != nil {
		t.Fatal(n, id, err)
	}
	first, err := f.Next(ctx, "reminders", b, rules...)
	if err != nil || first.Sequence() != 1 || len(first.Changed) != 48 || len(first.Withdrawn) != 0 {
		t.Fatal(first, err)
	}
	if ok, err := first.Ack(ctx); err != nil || !ok {
		t.Fatal(ok, err)
	}
	interrupted, err := f.Next(ctx, "reminders", b, rules...)
	if err != nil || interrupted.Sequence() != 2 || interrupted.Withdrawn["payer/0"] != r.Proof {
		t.Fatal(interrupted, err)
	}
}

func (r replayCase) resumeFeed(t *testing.T, a *kf.Engine, b attribution.Bindings, rules []dependency.Rule) {
	ctx := t.Context()
	f := attribution.Feed{Store: a, Name: "billing/payer"}
	missing := b
	missing.Studies = nil
	if d, err := f.Next(ctx, "reminders", missing, rules...); err == nil || d != nil {
		t.Fatal("missing studies", err)
	}
	read := func(consumer string) *attribution.Delivery {
		d, err := f.Next(ctx, consumer, b, rules...)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	d := read("reminders")
	if d == nil || d.Sequence() != 2 || d.Checkpoint() != r.Pending || len(d.Withdrawn) != 48 || d.Withdrawn["payer/0"] != r.Proof || !slices.IsSorted(d.Changed) {
		t.Fatal(d)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if ok, err := d.Ack(canceled); !errors.Is(err, context.Canceled) || ok {
		t.Fatal(ok, err)
	}
	duplicate := read("reminders")
	raceCAS(t, func() (bool, error) { return d.Ack(ctx) })
	latest := read("reminders")
	if latest == nil || latest.Sequence() != 3 || latest.Checkpoint() != r.Paid || len(latest.Withdrawn) != 0 || len(latest.Changed) != 48 {
		t.Fatal(latest)
	}
	if ok, err := latest.Ack(ctx); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if ok, err := duplicate.Ack(ctx); ok || err != nil {
		t.Fatal("late ack", ok, err)
	}
	if read("reminders") != nil || read("research").Sequence() != 1 {
		t.Fatal("wrong consumer progress")
	}
	raceCAS(t, func() (bool, error) { return f.Publish(ctx, 3, latest.Tracker) })
	same := read("reminders")
	if same == nil || same.Sequence() != 4 || len(same.Withdrawn) != 0 || len(same.Changed) != 0 {
		t.Fatal(same)
	}
}

func raceCAS(t *testing.T, fn func() (bool, error)) {
	t.Helper()
	var winners atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 16 {
		wg.Go(func() {
			<-start
			ok, err := fn()
			if err != nil {
				t.Error(err)
			}
			if ok {
				winners.Add(1)
			}
		})
	}
	close(start)
	wg.Wait()
	if winners.Load() != 1 {
		t.Fatal(winners.Load())
	}
}

// One logical publication flips 48 decisions. Each independent consumer
// must observe every edge in order, including the repeated checkpoint IDs.
func BenchmarkAttributionFeed(b *testing.B) {
	r := replayCase{Dir: b.TempDir()}
	in := r.publish(b)
	ctx := b.Context()
	var calls int
	binding := attribution.Bindings{Model: semantic.KV(), Definition: paymentDefinition(b, &calls), Base: in.pins, Events: in.pins, Studies: in.studies}
	rules := replayRules(&calls)
	f := attribution.Feed{Store: in.archive.(*kf.Engine), Name: "billing/payer"}
	const waves = 16
	for i := range waves {
		id := r.Paid
		if i%2 != 0 {
			id = r.Pending
		}
		tr, err := attribution.Restore(ctx, in.archive, id, binding, rules...)
		if err != nil {
			b.Fatal(err)
		}
		if ok, err := f.Publish(ctx, uint64(i), tr); !ok || err != nil {
			b.Fatal(err)
		}
	}
	for _, n := range []int{1, 8, 32} {
		b.Run(fmt.Sprintf("consumers=%d", n), func(b *testing.B) {
			if b.N != 1 {
				b.Fatal("use -benchtime=1x")
			}
			lat := make([]time.Duration, waves*n)
			var wg sync.WaitGroup
			start := make(chan struct{})
			for j := range n {
				wg.Go(func() {
					name := fmt.Sprintf("%d/%d", n, j)
					<-start
					for i := range waves {
						begin := time.Now()
						d, err := f.Next(ctx, name, binding, rules...)
						if err != nil || d == nil || d.Sequence() != uint64(i+1) || len(d.Changed) != 48 || len(d.Withdrawn) != 48*(i%2) {
							b.Error(name, i, err)
							return
						}
						if ok, err := d.Ack(ctx); !ok || err != nil {
							b.Error(ok, err)
							return
						}
						lat[j*waves+i] = time.Since(begin)
					}
				})
			}
			b.ResetTimer()
			close(start)
			wg.Wait()
			b.StopTimer()
			slices.Sort(lat)
			for _, p := range []int{50, 95, 99} {
				b.ReportMetric(float64(lat[(len(lat)*p-1)/100])/1e6, fmt.Sprintf("p%d-ms", p))
			}
			b.ReportMetric(float64(len(lat))/b.Elapsed().Seconds(), "deliveries/s")
		})
	}
	if calls != 0 {
		b.Fatal("unexpected evaluation", calls)
	}
}

// The two studies live on distinct stores in this fixture. Each immutable
// key has a single content address, so historical versions can coexist.
type domainHistory struct {
	evidence.Archive
	previous evidence.Reader
}

func (h domainHistory) GetVersion(key string, n uint64) (evidence.Version, bool, error) {
	v, ok, err := h.Archive.GetVersion(key, n)
	if err != nil || ok {
		return v, ok, err
	}
	return h.previous.GetVersion(key, n)
}

func TestAttributionFeedChanges(t *testing.T) {
	r := replayCase{Dir: t.TempDir()}
	in := r.publish(t)
	ctx := t.Context()
	var calls int
	rules := replayRules(&calls)
	b := attribution.Bindings{Model: semantic.KV(), Definition: paymentDefinition(t, &calls), Base: in.pins, Events: in.pins, Studies: in.studies}
	initial, err := attribution.Restore(ctx, in.archive, r.Paid, b, rules...)
	if err != nil {
		t.Fatal(err)
	}
	reissued, err := evidence.Open(ctx, in.pins, r.Reissued)
	if err != nil {
		t.Fatal(err)
	}
	revised, _, err := initial.Refresh(ctx, initial.Ontology(), reissued)
	if err != nil {
		t.Fatal(err)
	}
	shifted := r.store(t, "registrySwap", true)
	registry := studyIn(t, shifted, datasetIn(t, shifted, "registry", "swap"), "registry", 2)
	payer := ownership
	payer.Role = "payer"
	oldBilling := b.Studies["billing"]
	b.Studies["billing"] = in.studies["billingswap"]
	conflict, err := attribution.Restore(ctx, in.archive, r.Conflict, b, rules...)
	if err != nil {
		t.Fatal(err)
	}
	o, err := conflict.Ontology().Learn(ctx, payer, registry)
	if err != nil {
		t.Fatal(err)
	}
	moved, impact, err := revised.Refresh(ctx, o, nil)
	if err != nil || len(impact.Withdrawn) != 2 {
		t.Fatal(impact, err)
	}
	b.Studies["registry"] = domainHistory{shifted, in.studies["registry"]}
	b.Studies["billing"] = domainHistory{in.studies["billingswap"], oldBilling}
	f := attribution.Feed{Store: in.archive.(*kf.Engine), Name: "changes"}
	for i, tr := range []*attribution.Tracker{initial, revised, moved} {
		if ok, err := f.Publish(ctx, uint64(i), tr); !ok || err != nil {
			t.Fatal(ok, err)
		}
	}
	for i := range 3 {
		d, err := f.Next(ctx, "orders", b, rules...)
		if err != nil || d == nil {
			t.Fatal(err)
		}
		if i == 1 && (len(d.Withdrawn) != 0 || !slices.Equal(d.Changed, []string{"payer/0"})) {
			t.Fatal("proof-only", d)
		}
		if i == 2 {
			if len(d.Withdrawn) != 2 || d.Withdrawn["payer/0"] != impact.Withdrawn["payer/0"] || d.Withdrawn["payer/1"] != impact.Withdrawn["payer/1"] {
				t.Fatal(d.Withdrawn)
			}
			if value, _ := d.Tracker.Graph().Get("payer/1", "value"); string(value) != string(profile.True) {
				t.Fatal("wrong attributed payer")
			}
		}
		if ok, err := d.Ack(ctx); err != nil || !ok {
			t.Fatal(ok, err)
		}
	}
	x, err := profile.Build(reissued, b.Definition, 1)
	if err != nil {
		t.Fatal(err)
	}
	queries := map[string]attribution.Query{}
	for i := range 48 {
		queries[fmt.Sprintf("payer/%d", i)] = attribution.Query{Predicate: payer, Key: fmt.Sprintf("m:M%d", i), Object: "book"}
	}
	reject := func() {
		t.Helper()
		candidate, err := attribution.Track(ctx, x, o, queries, rules...)
		if err != nil {
			t.Fatal(err)
		}
		if ok, err := f.Publish(ctx, 3, candidate); ok || !errors.Is(err, attribution.ErrFeed) {
			t.Fatal("incompatible publication", ok, err)
		}
	}
	rules[0].Revision = "other"
	reject()
	rules[0].Revision = "1"
	delete(queries, "payer/1")
	reject()
}
