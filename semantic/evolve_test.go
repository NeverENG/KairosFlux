package semantic_test

import (
	"context"
	"errors"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/evolution"
	"github.com/ChronoBrew/KairosFlux/profile"
	"github.com/ChronoBrew/KairosFlux/profile/attribution"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

func paymentPlan(t *testing.T) (attribution.Feed, attribution.Plan, *kf.Engine) {
	t.Helper()
	r := replayCase{Dir: t.TempDir()}
	in := r.publish(t)
	db := in.pins.(*kf.Engine)
	var calls int
	b := attribution.Bindings{Model: semantic.KV(), Definition: paymentDefinition(t, &calls), Base: db, Events: db, Studies: in.studies}
	return attribution.Feed{Name: "billing/payer", Store: in.archive.(*kf.Engine)}, attribution.Plan{
		Seed: r.Paid, Bindings: b, Rules: replayRules(&calls),
		Inputs: []evolution.Input{{Store: db, Source: "payments", Key: "txn/1"}},
	}, db
}

func TestEvolvePayment(t *testing.T) {
	f, p, db := paymentPlan(t)
	// The seed is version one. The fixture already wrote identical version two.
	for i, kind := range []string{"reversed", "paid"} {
		if _, err := db.PutVersioned("txn/1", []byte(kind), int64(i+3), "billing", 1); err != nil {
			t.Fatal(err)
		}
	}
	for _, stop := range []uint64{3, 4} {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		p.Committed = func(seq uint64, r attribution.Report) {
			t.Logf("seq=%d changed=%d evaluated=%d reused=%d withdrawn=%d", seq, r.Rechecked, len(r.Dependencies.Steps), r.Dependencies.Reused, len(r.Withdrawn))
			if seq > 1 && (r.Rechecked != 1 || r.Dependencies.Reused != 47 || len(r.Dependencies.Steps) != 1) {
				t.Errorf("unexpected propagation %+v", r)
			}
			if (seq >= 3) != (r.Withdrawn["payer/0"] != "") {
				t.Errorf("withdrawal %d %v", seq, r.Withdrawn)
			}
			if seq == stop {
				cancel()
			}
		}
		err := f.Evolve(ctx, p)
		cancel()
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		n, id, err := f.Head(t.Context())
		if err != nil || n != stop {
			t.Fatal(n, err)
		}
		tr, err := attribution.Restore(t.Context(), f.Store, id, p.Bindings, p.Rules...)
		if err != nil {
			t.Fatal(err)
		}
		d, err := tr.Explain("payer/0")
		want := profile.True
		if stop == 3 {
			want = profile.Unknown
		}
		if err != nil || d.Result == nil || d.Result.Value != want {
			t.Fatal(d, err)
		}
	}
}
