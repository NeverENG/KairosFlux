package semantic_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/semantic"
)

func TestSharedInvestigation(t *testing.T) {
	ctx := t.Context()
	base, _ := dataset(t, "", "")
	o, _ := semantic.KV().Ontology(base)
	q := semantic.Question{Source: "members", Key: "m:M0"}
	var calls atomic.Int64
	counted := func(p semantic.Provider) semantic.Provider {
		ask := p.Ask
		p.Ask = func(ctx context.Context, i semantic.Inquiry) (semantic.Study, error) {
			calls.Add(1)
			return ask(ctx, i)
		}
		return p
	}
	a, b := counted(publish(t, "billing", "", ownership)), counted(publish(t, "registry", "", ownership))
	const n = 32
	for _, share := range []bool{false, true} {
		calls.Store(0)
		plan := func(ctx context.Context, q semantic.Question) (semantic.Investigation, error) {
			return o.Plan(ctx, q, a, b)
		}
		if share {
			s, err := o.Share(8<<20, a, b)
			if err != nil {
				t.Fatal(err)
			}
			plan = s.Plan
		}
		plans := make([]semantic.Investigation, n)
		for j := range plans {
			var err error
			plans[j], err = plan(ctx, q)
			if err != nil {
				t.Fatal(err)
			}
		}
		lat := make([]time.Duration, n)
		var wg, ready sync.WaitGroup
		start := make(chan struct{})
		ready.Add(n)
		for j := range n {
			wg.Go(func() {
				ready.Done()
				<-start
				at := time.Now()
				r, err := plans[j].Run(ctx, 2)
				lat[j] = time.Since(at)
				if err != nil || len(r.Conclusions) != 1 || r.Conclusions[0].After.State != semantic.Corroborated || len(r.Conclusions[0].After.Evidence) != 2 {
					t.Errorf("unexpected report %v %v", r.Attempts, err)
					return
				}
				r.Conclusions[0].After.Evidence[0].Binding.Left.Key = "private"
			})
		}
		ready.Wait()
		begin := time.Now()
		close(start)
		wg.Wait()
		elapsed := time.Since(begin)
		slices.Sort(lat)
		t.Logf("A2A agents=%d shared=%t calls=%d elapsed=%s p50=%s max=%s", n, share, calls.Load(), elapsed, lat[n/2], lat[n-1])
		if !share {
			if calls.Load() != n*2 {
				t.Fatal(calls.Load())
			}
			continue
		}
		if calls.Load() != 2 {
			t.Fatal(calls.Load())
		}
		for _, key := range []string{"m:M0", "m:M1"} {
			p, err := plan(ctx, semantic.Question{Source: q.Source, Key: key})
			if err != nil || p.Steps()[0].Action != semantic.Reuse {
				t.Fatal(err, p.Steps())
			}
			r, err := p.Run(ctx, 0)
			if err != nil || r.Conclusions[0].After.State != semantic.Corroborated || r.Conclusions[0].After.Evidence[0].Binding.Left.Key != key {
				t.Fatal(err, r.Attempts)
			}
		}
	}
	// A changed capability must reverify and expose a counterexample.
	next, err := o.Share(8<<20, b, publish(t, "billing", "swap", ownership))
	if err != nil {
		t.Fatal(err)
	}
	p, err := next.Plan(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	for _, budget := range []int{2, 0} {
		r, err := p.Run(ctx, budget)
		if err != nil || r.Conclusions[0].After.State != semantic.Conflicting {
			t.Fatal(err, r.Attempts)
		}
	}
}

func TestInvestigationReplansAfterFailure(t *testing.T) {
	ctx := t.Context()
	base, _ := dataset(t, "", "")
	o, _ := semantic.KV().Ontology(base)
	a, b := publish(t, "billing", "", ownership), publish(t, "registry", "", ownership)
	ask := a.Ask
	var calls atomic.Int64
	a.Ask = func(ctx context.Context, i semantic.Inquiry) (semantic.Study, error) {
		if calls.Add(1) == 1 {
			return semantic.Study{}, errors.New("unavailable")
		}
		return ask(ctx, i)
	}
	s, err := o.Share(8<<20, a, b)
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []semantic.IdentityState{semantic.Pending, semantic.Pending, semantic.Corroborated} {
		plan, err := s.Plan(ctx, semantic.Question{Source: "members", Key: "m:M0"})
		if err != nil {
			t.Fatal(err)
		}
		if i == 1 && plan.Steps()[0].Domain != "registry" {
			t.Fatal(plan.Steps())
		}
		r, err := plan.Run(ctx, 1)
		if err != nil || r.Conclusions[0].After.State != want {
			t.Fatal(err, r.Attempts)
		}
	}
	if calls.Load() != 2 {
		t.Fatal(calls.Load())
	}
}
