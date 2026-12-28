package semantic_test

import (
	"context"
	"errors"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/evidence"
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

// A source with a hole behind the committed head cannot justify skipping
// straight to a proof that happens to agree with the old conclusion.
type missingPayment struct{ *kf.Engine }

func (s missingPayment) GetVersion(key string, seq uint64) (evidence.Version, bool, error) {
	if key == "txn/1" && seq == 3 {
		return evidence.Version{}, false, nil
	}
	return s.Engine.GetVersion(key, seq)
}

func TestEvolveReopen(t *testing.T) {
	r := replayCase{Dir: t.TempDir()}
	bind := func(t *testing.T, in replayInputs) (attribution.Feed, attribution.Plan) {
		t.Helper()
		var calls int
		return attribution.Feed{Store: in.archive.(*kf.Engine), Name: "restart"}, attribution.Plan{
			Seed: r.Paid, Rules: replayRules(&calls),
			Bindings: attribution.Bindings{Model: semantic.KV(), Definition: paymentDefinition(t, &calls), Base: in.pins, Events: in.pins, Studies: in.studies},
			Inputs:   []evolution.Input{{Source: "payments", Key: "txn/1", Store: in.pins.(*kf.Engine)}},
		}
	}
	if !t.Run("commit and close", func(t *testing.T) {
		in := r.publish(t)
		f, p := bind(t, in)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		p.Committed = func(n uint64, _ attribution.Report) {
			if n == 2 {
				cancel()
			}
		}
		if err := f.Evolve(ctx, p); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		for i, v := range []string{"reversed", "paid"} {
			if _, err := in.pins.(*kf.Engine).PutVersioned("txn/1", []byte(v), int64(i+3), "billing", 1); err != nil {
				t.Fatal(err)
			}
		}
	}) {
		return
	}
	db := r.store(t, "pins", false)
	f, p := bind(t, replayInputs{archive: r.store(t, "archive", false), pins: db, studies: map[string]evidence.Archive{
		"registry": r.store(t, "registry", false), "billing": r.store(t, "billing", false),
	}})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	p.Seed = "" // no bootstrap checkpoint available on this process
	p.Inputs[0].Store = missingPayment{db}
	if err := f.Evolve(ctx, p); !errors.Is(err, evidence.ErrEvidence) {
		t.Fatal(err)
	}
	if n, _, err := f.Head(ctx); err != nil || n != 2 {
		t.Fatal(n, err)
	}
	p.Inputs[0].Store = db
	count := 0
	p.Committed = func(n uint64, report attribution.Report) {
		count++
		if n != uint64(2+count) || report.Withdrawn["payer/0"] == "" {
			t.Error(n, report.Withdrawn)
		}
		if n == 4 {
			cancel()
		}
	}
	if err := f.Evolve(ctx, p); !errors.Is(err, context.Canceled) || count != 2 {
		t.Fatal(count, err)
	}
}
