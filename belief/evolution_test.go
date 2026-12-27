package belief

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"testing"

	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

func sample() (Hypothesis, Program) {
	m := Miner{"1", func(source string, data []byte) (map[string]string, error) {
		return map[string]string{"status": string(data)}, nil
	}}
	params, _ := json.Marshal(Implication{Attribute{"orders", "status", "paid"}, Attribute{"receipts", "status", "yes"}})
	return Hypothesis{"orders", implication, "1", params}, m.Program()
}

func TestIncrementalLedgerAgainstFullVerification(t *testing.T) {
	ctx := context.Background()
	f := fixture{memory{}, memory{}, memory{}}
	h, p := sample()
	policy := Policy{1, 1}
	b, err := Verify(ctx, f.store, f.snapshot(t, true), h, p, policy)
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(7008))
	var checkpoint string
	// Keep upstream sequences monotonic across withdrawal and reinsertion.
	write := func(m memory, key, value string, seq int) {
		m[key] = evidence.Version{LogicalKey: key, Seq: uint64(seq), Payload: []byte(value)}
	}
	for turn := range 128 {
		for op := range 4 {
			seq := turn*4 + op + 1
			k := fmt.Sprint(rng.Intn(20))
			switch rng.Intn(7) {
			case 0:
				write(f.orders, k, "paid", seq)
			case 1:
				write(f.orders, k, "pending", seq)
			case 2:
				delete(f.orders, k)
			case 3:
				delete(f.receipts, k)
			case 4:
				write(f.receipts, k, "no", seq)
			default:
				write(f.receipts, k, "yes", seq)
			}
		}
		s := f.snapshot(t, rng.Intn(5) > 0)
		next, impact, err := b.Advance(ctx, s)
		if err != nil {
			t.Fatal(turn, err)
		}
		if b.ID() != next.ID() {
			var written frame
			if err := json.Unmarshal(f.store[prefix+next.ID()].Payload, &written); err != nil {
				t.Fatal(err)
			}
			if next.depth == 0 {
				checkpoint = next.ID()
			} else if len(written.Trials) != len(impact.Checked) {
				t.Fatal("non-incremental frame", turn)
			}
		}
		full, err := Verify(ctx, f.store, s, h, p, policy)
		if err != nil {
			t.Fatal(err)
		}
		restored, err := Open(ctx, f.store, next.ID(), p)
		if err != nil {
			t.Fatal(turn, err)
		}
		for _, got := range []*Belief{next, restored} {
			if !reflect.DeepEqual(got.rec.Trials, full.rec.Trials) || got.result != full.result || got.Receipt().Proof != full.Receipt().Proof || !reflect.DeepEqual(got.used, full.used) {
				t.Fatal(turn, impact, got.result, full.result)
			}
		}
		b = restored
	}
	if checkpoint == "" {
		t.Fatal("did not cross checkpoint boundary")
	}
	// The checkpoint is a recovery boundary, not a dependency on its parent.
	cp, err := Open(ctx, f.store, checkpoint, p)
	if err != nil {
		t.Fatal(err)
	}
	delete(f.store, prefix+cp.ParentID())
	if _, err := Open(ctx, f.store, checkpoint, p); err != nil {
		t.Fatal(err)
	}
	if _, _, err := cp.Previous(ctx); !errors.Is(err, evidence.ErrEvidence) {
		t.Fatal(err)
	}
}

func TestRefutationProofCutoff(t *testing.T) {
	ctx := context.Background()
	f := fixture{memory{}, memory{}, memory{}}
	h, p := sample()
	for _, key := range []string{"a", "b"} {
		f.orders.set(key, "paid")
		f.receipts.set(key, "no")
	}
	b, err := Verify(ctx, f.store, f.snapshot(t, true), h, p, Policy{1, 1})
	if err != nil {
		t.Fatal(err)
	}
	input := func(b *Belief) dependency.Input {
		return dependency.Input{Snapshot: b.snapshot, Projections: []dependency.Projection{b.Project("signal")}}
	}
	var rules []dependency.Rule
	for _, field := range []string{"state", "verification", "proof", "revision"} {
		rules = append(rules, dependency.Rule{ID: field, Revision: "1", Eval: func(_ context.Context, v *dependency.View) (dependency.Fields, error) {
			x, _ := v.Projected("signal", field)
			return dependency.Fields{"value": x}, nil
		}})
	}
	g, err := dependency.Build(ctx, input(b), rules...)
	if err != nil {
		t.Fatal(err)
	}
	advance := func(k, value string, want ...string) {
		t.Helper()
		f.receipts.set(k, value)
		next, _, err := b.Advance(ctx, f.snapshot(t, true))
		if err != nil {
			t.Fatal(err)
		}
		updated, r, err := g.Refresh(ctx, input(next))
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, step := range r.Steps {
			got = append(got, step.Rule)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatal(got, want)
		}
		b, g = next, updated
	}
	advance("b", "yes", "verification", "revision")
	advance("a", "no", "proof", "revision")
	advance("a", "yes", "state", "verification", "proof", "revision")
}
