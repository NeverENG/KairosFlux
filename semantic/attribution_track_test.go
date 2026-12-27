package semantic_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/profile"
	"github.com/ChronoBrew/KairosFlux/profile/attribution"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

type subscriptions struct {
	verified, pending, conflict, rebound semantic.Ontology
	paid                                 *profile.Index
	removed, reissued, complete          *evidence.Snapshot
	queries                              map[string]attribution.Query
	rules                                []dependency.Rule
}

func newSubscriptions(t testing.TB) subscriptions {
	t.Helper()
	ctx := t.Context()
	base, archive := dataset(t, "", "")
	o, err := semantic.KV().Ontology(base)
	if err != nil {
		t.Fatal(err)
	}
	run := func(p semantic.Predicate, budget int, providers ...semantic.Provider) semantic.Ontology {
		plan, err := o.Plan(ctx, semantic.Question{Source: member.Source, Key: "m:M0", Role: p.Role, Target: account}, providers...)
		if err != nil {
			t.Fatal(err)
		}
		r, err := plan.Run(ctx, budget)
		if err != nil {
			t.Fatal(err)
		}
		for _, step := range r.Attempts {
			if step.Err != nil {
				t.Fatal(step.Err)
			}
		}
		o = r.Ontology
		return o
	}
	payer := ownership
	payer.Role = "payer"
	run(ownership, 2, publish(t, "registry", "", ownership), publish(t, "billing", "", ownership))
	a := publish(t, "registry", "", payer)
	b := publish(t, "billing", "", payer)
	revised := publish(t, "billing", "swap", payer)
	var f subscriptions
	f.verified = run(payer, 2, a, b)
	f.pending = run(payer, 0, a, revised)
	f.conflict = run(payer, 1, a, revised)
	f.rebound = run(payer, 1, publish(t, "registry", "swap", payer), revised)

	target, _ := base.Sources()[account.Source].Lookup("acct/X900")
	group, err := attribution.Group(payer, target, "book")
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("paid")
	seq, ok, err := archive.PutVersionedIf("txn/1", 0, payload, 1, "test", 1)
	if err != nil || !ok {
		t.Fatal(err)
	}
	src := evidence.Source{Reader: archive, Cut: evidence.Cut{Name: "payments", Position: "1", Refs: []evidence.Ref{evidence.Pin("txn/1", seq, payload)}}}
	events, err := evidence.Capture(ctx, archive, base.Scope(), src)
	if err != nil {
		t.Fatal(err)
	}
	def := profile.Definition{Revision: "paid/v1", Steps: []string{"paid"}, Decode: func(b []byte) (profile.Event, error) {
		return profile.Event{Group: group, Kind: string(b), At: 1}, nil
	}}
	f.paid, err = profile.Build(events, def, 1)
	if err != nil {
		t.Fatal(err)
	}
	src.Position = "2"
	src.Refs = nil
	f.removed, err = events.Advance(ctx, archive, src)
	if err != nil {
		t.Fatal(err)
	}
	src.Position = "3"
	src.Complete = true
	f.complete, err = f.removed.Advance(ctx, archive, src)
	if err != nil {
		t.Fatal(err)
	}
	revisedSeq, ok, err := archive.PutVersionedIf("txn/1", seq, payload, 2, "test", 2)
	if err != nil || !ok {
		t.Fatal(err)
	}
	src.Position = "4"
	src.Complete = false
	src.Refs = []evidence.Ref{evidence.Pin("txn/1", revisedSeq, payload)}
	f.reissued, err = events.Advance(ctx, archive, src)
	if err != nil {
		t.Fatal(err)
	}
	f.queries = map[string]attribution.Query{}
	for _, p := range []semantic.Predicate{payer, ownership} {
		for i := range 48 {
			alias := fmt.Sprintf("%s/%d", p.Role, i)
			f.queries[alias] = attribution.Query{Predicate: p, Key: fmt.Sprintf("m:M%d", i), Object: "book"}
			for _, field := range []string{"value", "proof", "state"} {
				f.rules = append(f.rules, dependency.Rule{ID: alias + "/" + field, Revision: "1", Eval: func(_ context.Context, v *dependency.View) (dependency.Fields, error) {
					if data, ok := v.Projected(alias, field); ok {
						return dependency.Fields{"answer": data}, nil
					}
					return nil, nil
				}})
			}
		}
	}
	return f
}

func (f subscriptions) track(t testing.TB) *attribution.Tracker {
	t.Helper()
	tr, err := attribution.Track(t.Context(), f.paid, f.verified, f.queries, f.rules...)
	if err != nil {
		t.Fatal(err)
	}
	return tr
}

func TestAttributionWithdrawal(t *testing.T) {
	f := newSubscriptions(t)
	t.Run("follow the current payer", f.followPayer)
	ctx := t.Context()
	initial := f.track(t)
	if _, err := attribution.Track(ctx, f.paid, f.verified, map[string]attribution.Query{"invalid": {Key: "m:M0"}}); err != profile.ErrInvalidInput {
		t.Fatal("invalid role", err)
	}
	fail := errors.New("rule rejected revision")
	gated, err := attribution.Track(ctx, f.paid, f.verified, f.queries, dependency.Rule{ID: "gate", Revision: "1", Eval: func(_ context.Context, v *dependency.View) (dependency.Fields, error) {
		if _, ok := v.Projected("payer/0", "value"); !ok {
			return nil, fail
		}
		return nil, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	if next, r, err := gated.Refresh(ctx, f.pending, nil); !errors.Is(err, fail) || next != nil || len(r.Withdrawn) != 0 {
		t.Fatal("partial result on failure", err)
	}

	d, err := initial.Explain("payer/0")
	if err != nil || d.Result == nil || d.Result.Value != profile.True {
		t.Fatal(d, err)
	}
	proof := d.Proof
	d.Result.Certain[0].Step = "edited"
	d.Identity.Evidence[0].Snapshot = "edited"
	compare := func(tr *attribution.Tracker, x *profile.Index, o semantic.Ontology) {
		t.Helper()
		for alias, q := range f.queries {
			want, err := attribution.Lookup(x, o, q.Predicate, q.Key, q.Object)
			if err != nil {
				t.Fatal(err)
			}
			fields := map[string]string{"state": string(want.Identity.State)}
			if want.Result != nil {
				fields["value"] = string(want.Result.Value)
				fields["proof"] = want.Proof
			}
			for _, k := range []string{"state", "value", "proof"} {
				value, ok := tr.Graph().Get(alias+"/"+k, "answer")
				expected, present := fields[k]
				if ok != present || string(value) != expected {
					t.Fatalf("%s/%s got %q want %q", alias, k, value, expected)
				}
			}
		}
	}
	advance := func(tr *attribution.Tracker, o semantic.Ontology, s *evidence.Snapshot, checked, withdrawn, ran int) *attribution.Tracker {
		t.Helper()
		next, r, err := tr.Refresh(ctx, o, s)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("checked=%d withdrawn=%d evaluated=%d reused=%d", r.Rechecked, len(r.Withdrawn), len(r.Dependencies.Steps), r.Dependencies.Reused)
		if r.Rechecked != checked || len(r.Withdrawn) != withdrawn || len(r.Dependencies.Steps) != ran || r.Dependencies.Reused != len(f.rules)-ran {
			t.Fatal("unexpected fanout")
		}
		if withdrawn > 0 && r.Withdrawn["payer/0"] != proof {
			t.Fatal("lost superseded proof")
		}
		return next
	}
	compare(initial, f.paid, f.verified)
	pending := advance(initial, f.pending, nil, 48, 48, 144)
	compare(pending, f.paid, f.pending)
	disputed := advance(pending, f.conflict, nil, 48, 0, 140)
	compare(disputed, f.paid, f.conflict)
	direct := advance(initial, f.conflict, nil, 48, 2, 52)
	compare(direct, f.paid, f.conflict)
	restored := advance(disputed, f.verified, nil, 48, 0, 52)
	compare(restored, f.paid, f.verified)
	removed := advance(restored, f.verified, f.removed, 1, 1, 2)
	empty, _, err := f.paid.Refresh(f.removed)
	if err != nil {
		t.Fatal(err)
	}
	compare(removed, empty, f.verified)
	advance(removed, f.verified, f.removed, 0, 0, 0)
	// A replacement receipt changes the proof only. Complete coverage can
	// turn unknown into false even for a subject without an event group.
	reissued := advance(initial, f.verified, f.reissued, 1, 0, 1)
	updated, _, err := f.paid.Refresh(f.reissued)
	if err != nil {
		t.Fatal(err)
	}
	compare(reissued, updated, f.verified)
	complete, r, err := removed.Refresh(ctx, f.verified, f.complete)
	if err != nil || r.Rechecked != 96 || len(r.Withdrawn) != 96 || len(r.Dependencies.Steps) != 192 {
		t.Fatal("coverage", err)
	}
	full, _, err := empty.Refresh(f.complete)
	if err != nil {
		t.Fatal(err)
	}
	compare(complete, full, f.verified)

	// Both providers agree on a new mapping. The account changed even if
	// neither subject has a visible payment. Its old attribution must retire.
	rebound, r, err := removed.Refresh(ctx, f.rebound, nil)
	if err != nil || len(r.Withdrawn) != 2 || len(r.Dependencies.Steps) != 48 {
		t.Fatal("rebinding", err, len(r.Withdrawn), len(r.Dependencies.Steps))
	}
	compare(rebound, empty, f.rebound)
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Go(func() {
			o, s := f.conflict, f.removed
			if i%2 == 1 {
				o, s = f.verified, f.reissued
			}
			branch, r, err := initial.Refresh(ctx, o, s)
			if err != nil {
				t.Error(err)
				return
			}
			v, ok := branch.Graph().Get("payer/0/value", "answer")
			if i%2 == 0 && (ok || len(r.Withdrawn) != 2) || i%2 == 1 && (!ok || string(v) != "true" || len(r.Withdrawn) != 0) {
				t.Error("mixed branch", i, string(v))
			}
		})
	}
	wg.Wait()
	compare(initial, f.paid, f.verified)
	if d, err = initial.Explain("payer/0"); err != nil || d.Proof != proof || d.Result.Certain[0].Step != "paid" {
		t.Fatal("mutable history")
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	if next, _, err := initial.Refresh(cancelCtx, f.pending, nil); next != nil || !errors.Is(err, context.Canceled) {
		t.Fatal("published cancelled branch")
	}
	if next, _, err := initial.Refresh(ctx, semantic.Ontology{}, nil); next != nil || err != semantic.ErrCutMismatch {
		t.Fatal("accepted invalid ontology")
	}
}

// The payment still exists after a reassignment. A presence-only consumer
// can reuse its answer, but the proof subscription must follow the new payer.
func (f subscriptions) followPayer(t *testing.T) {
	ctx := t.Context()
	aliases := []string{"payer/0", "payer/1"}
	queries := map[string]attribution.Query{}
	for _, id := range aliases {
		queries[id] = f.queries[id]
	}
	selectPaid := dependency.Rule{ID: "payment", Revision: "1", Eval: func(_ context.Context, v *dependency.View) (dependency.Fields, error) {
		for _, id := range aliases {
			value, _ := v.Projected(id, "value")
			if string(value) == string(profile.True) {
				proof, _ := v.Projected(id, "proof")
				return dependency.Fields{"exists": []byte("yes"), "proof": proof}, nil
			}
		}
		return nil, nil
	}}
	presence := dependency.Rule{ID: "presence", Revision: "1", Eval: func(_ context.Context, v *dependency.View) (dependency.Fields, error) {
		if _, ok := v.Get("payment", "exists"); ok {
			return dependency.Fields{"show": []byte("yes")}, nil
		}
		return nil, nil
	}}
	original, err := attribution.Track(ctx, f.paid, f.verified, queries, selectPaid, presence)
	if err != nil {
		t.Fatal(err)
	}
	check := func(tr *attribution.Tracker, want string) {
		t.Helper()
		for _, id := range aliases {
			readers := tr.Graph().Subscribers(dependency.Read{Kind: dependency.Projected, Source: id, Key: "proof"})
			if id == want {
				if !slices.Equal(readers, []string{"payment"}) {
					t.Fatal("missing reader", id, readers)
				}
				decision, err := tr.Explain(id)
				stored, ok := tr.Graph().Get("payment", "proof")
				if err != nil || !ok || string(stored) != decision.Proof {
					t.Fatal("stale proof", id, err)
				}
			} else if len(readers) != 0 {
				t.Fatal("obsolete subscription", id)
			}
		}
		if _, show := tr.Graph().Get("presence", "show"); show != (want != "") {
			t.Fatal("stale presence")
		}
	}
	check(original, aliases[0])
	moved, r, err := original.Refresh(ctx, f.rebound, nil)
	if err != nil || len(r.Dependencies.Steps) != 1 || !slices.Equal(r.Dependencies.Steps[0].Changed, []string{"proof"}) {
		t.Fatal("reassignment", err, r.Dependencies)
	}
	check(moved, aliases[1])
	reissued, r, err := moved.Refresh(ctx, f.rebound, f.reissued)
	if err != nil || len(r.Dependencies.Steps) != 1 {
		t.Fatal("new receipt", err)
	}
	check(reissued, aliases[1])
	blocked, r, err := reissued.Refresh(ctx, f.pending, nil)
	if err != nil || len(r.Dependencies.Steps) != 2 {
		t.Fatal("pending", err)
	}
	check(blocked, "")
	check(original, aliases[0])
}

func BenchmarkAttributionRefresh(b *testing.B) {
	f := newSubscriptions(b)
	ctx := b.Context()
	for _, kind := range []string{"event", "identity", "repeat"} {
		for _, incremental := range []bool{false, true} {
			b.Run(fmt.Sprintf("%s/incremental=%t", kind, incremental), func(b *testing.B) {
				tr := f.track(b)
				x := f.paid
				lat := make([]time.Duration, b.N)
				b.ResetTimer()
				for i := range b.N {
					o, s := f.verified, f.paid.Snapshot()
					if i%2 == 0 {
						switch kind {
						case "event":
							s = f.removed
						case "identity":
							o = f.conflict
						}
					}
					start := time.Now()
					var err error
					if incremental {
						tr, _, err = tr.Refresh(ctx, o, s)
					} else {
						if x.SnapshotID() != s.ID() {
							x, _, err = x.Refresh(s)
							if err != nil {
								b.Fatal(err)
							}
						}
						tr, err = attribution.Track(ctx, x, o, f.queries, f.rules...)
					}
					lat[i] = time.Since(start)
					if err != nil {
						b.Fatal(err)
					}
					value, ok := tr.Graph().Get("payer/0/value", "answer")
					want := string(profile.True)
					if i%2 == 0 && kind == "identity" {
						want = ""
					}
					if i%2 == 0 && kind == "event" {
						want = string(profile.Unknown)
					}
					if ok != (want != "") || string(value) != want {
						b.Fatal("stale result")
					}
				}
				b.StopTimer()
				slices.Sort(lat)
				for _, q := range []int{50, 95, 99} {
					b.ReportMetric(float64(lat[(len(lat)*q-1)/100])/1e3, fmt.Sprintf("p%d-us", q))
				}
			})
		}
	}
}
