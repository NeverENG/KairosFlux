package belief

import (
	"context"
	"testing"
)

func TestDiscoverCannotPeekAtHoldout(t *testing.T) {
	ctx := context.Background()
	f := fixture{memory{}, memory{}, memory{}}
	train, hold := keys(3, false), keys(2, true)
	for _, k := range train[:2] {
		f.orders.set(k, "paid")
		f.receipts.set(k, "yes")
	}
	f.orders.set(train[2], "pending")
	f.receipts.set(train[2], "no")
	for _, k := range hold {
		f.orders.set(k, "paid")
		f.receipts.set(k, "secret")
	}
	discovering := true
	m := Miner{"orders/1", func(source string, b []byte) (map[string]string, error) {
		if discovering && string(b) == "secret" {
			t.Fatal("validation payload reached miner")
		}
		return map[string]string{"status": string(b), "constant": "always"}, nil
	}}
	s := f.snapshot(t, true)
	proposals, err := m.Discover(ctx, s, "orders", 2)
	if err != nil || len(proposals) != 1 {
		t.Fatal(err, proposals)
	}
	p := proposals[0]
	if p.Rule.If.Value != "paid" || p.Rule.Then.Value != "yes" || p.Support != 2 {
		t.Fatal(p)
	}
	discovering = false
	b, err := Verify(ctx, f.store, s, p.Hypothesis, m.Program(), Policy{2, 2})
	if err != nil || b.result.State != Refuted || b.result.Validation.Contradicts != 2 {
		t.Fatal(err, b)
	}
	if b.Counterexamples(1)[0].Key != min(hold[0], hold[1]) {
		t.Fatal("unstable witness")
	}
	f.receipts.set(hold[0], "yes")
	next := f.snapshot(t, true)
	proposals, err = m.Discover(ctx, next, "orders", 2)
	if err != nil || len(proposals) != 1 || proposals[0].Hypothesis.ID() != p.Hypothesis.ID() {
		t.Fatal(proposals, err)
	}
	b, impact, err := b.Advance(ctx, next)
	if err != nil || b.result.State != Refuted || len(impact.Checked) != 1 {
		t.Fatal(err, impact)
	}
	f.receipts.set(hold[1], "yes")
	b, impact, err = b.Advance(ctx, f.snapshot(t, true))
	if err != nil || b.result.State != Supported || len(impact.Checked) != 1 {
		t.Fatal(err, impact)
	}
}

func TestNoRevivalAfterDiscoveryMismatch(t *testing.T) {
	ctx := context.Background()
	f := fixture{memory{}, memory{}, memory{}}
	for i, k := range keys(5, false) {
		f.orders.set(k, "paid")
		if i == 1 {
			f.receipts.set(k, "no")
		} else {
			f.receipts.set(k, "yes")
		}
	}
	m := Miner{"1", func(source string, data []byte) (map[string]string, error) {
		return map[string]string{"value": string(data)}, nil
	}}
	candidates, err := m.Discover(ctx, f.snapshot(t, true), "orders", 2)
	if err != nil || len(candidates) != 0 {
		t.Fatal(err, candidates)
	}
}
