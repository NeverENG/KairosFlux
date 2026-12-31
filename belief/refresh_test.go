package belief

import (
	"context"
	"reflect"
	"testing"
)

func TestPlanRefresh(t *testing.T) {
	ctx := t.Context()
	f := fixture{memory{}, memory{}, memory{}}
	train, hold := keys(3, false), keys(3, true)
	for _, k := range append(train, hold...) {
		f.orders.set(k, "paid")
		f.receipts.set(k, "yes")
	}
	f.orders.set(train[2], "pending")
	f.receipts.set(train[2], "no")
	f.receipts.set(hold[0], "partial")
	delete(f.receipts, hold[1])
	f.receipts.set(hold[2], "unknown")
	m := Miner{"one", func(source string, b []byte) (map[string]string, error) {
		if source == "orders" {
			return map[string]string{"state": string(b)}, nil
		}
		switch string(b) {
		case "partial":
			return map[string]string{"ready": "yes"}, nil
		case "unknown":
			return nil, nil
		}
		return map[string]string{"ready": string(b), "flag": string(b)}, nil
	}}
	snap := f.snapshot(t, true)
	p := Policy{2, 1}
	rows, err := m.Track(ctx, f.store, snap, "orders", p, 2, nil, nil)
	if err != nil || len(rows) != 2 {
		t.Fatal(rows, err)
	}
	all, err := m.PlanRefresh(ctx, rows, 10)
	if err != nil || len(all) != 3 || all[0].Key != hold[1] || all[0].Pin != nil || len(all[0].Needs) != 2 ||
		all[1].Key != hold[2] || all[1].Pin == nil || all[1].Pin.Seq != 2 || all[1].Snapshot != snap.ID() ||
		all[2].Key != hold[0] || len(all[2].Needs) != 1 || all[2].Needs[0].Field != "flag" {
		t.Fatal(all, err)
	}
	top, err := m.PlanRefresh(ctx, []Finding{rows[1], rows[0], rows[0]}, 2)
	if err != nil || !reflect.DeepEqual(top, all[:2]) {
		t.Fatal(top, err)
	}
	f.receipts.set(hold[1], "no")
	next, err := m.Track(ctx, f.store, f.snapshot(t, true), "orders", p, 2, []string{rows[0].Belief.ID(), rows[1].Belief.ID()}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if out, err := m.PlanRefresh(ctx, next, 1); err != nil || len(out) != 1 || out[0].Key != hold[2] {
		t.Fatal(out, err)
	}
	if out, err := m.PlanRefresh(ctx, []Finding{rows[0], next[1]}, 2); err == nil || out != nil {
		t.Fatal("mixed snapshots", out)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if out, err := m.PlanRefresh(canceled, rows, 1); err != context.Canceled || out != nil {
		t.Fatal(out, err)
	}
}

func TestGapIndexFollowsRevisions(t *testing.T) {
	ctx := t.Context()
	f := fixture{memory{}, memory{}, memory{}}
	train, hold := keys(3, false), keys(3, true)
	for _, k := range train {
		f.orders.set(k, "paid")
		f.receipts.set(k, "yes")
	}
	f.orders.set(train[2], "pending")
	f.receipts.set(train[2], "no")
	f.orders.set(hold[0], "paid")
	f.orders.set(hold[1], "paid")
	m := Miner{"one", func(_ string, b []byte) (map[string]string, error) {
		return map[string]string{"state": string(b)}, nil
	}}
	rows, err := m.Track(ctx, f.store, f.snapshot(t, true), "orders", Policy{2, 1}, 1, nil, nil)
	if err != nil || len(rows) != 1 {
		t.Fatal(rows, err)
	}
	check := func(b *Belief, want ...string) {
		t.Helper()
		reopened, err := Open(ctx, f.store, b.ID(), m.Program())
		if err != nil {
			t.Fatal(err)
		}
		for _, view := range []*Belief{b, reopened} {
			gaps, err := m.Gaps(ctx, view, 10)
			if err != nil || len(gaps) != len(want) || len(view.unknown) != len(want) {
				t.Fatal(gaps, want, err)
			}
			for i, k := range want {
				if gaps[i].Witness.Key != k || view.rec.Trials[k].Verdict != Unknown {
					t.Fatal(gaps, want)
				}
			}
		}
	}
	first := rows[0].Belief
	check(first, hold[0], hold[1])
	f.receipts.set(hold[0], "yes")
	delete(f.orders, hold[1])
	f.orders.set(hold[2], "paid")
	second, _, err := first.Advance(ctx, f.snapshot(t, true))
	if err != nil {
		t.Fatal(err)
	}
	check(second, hold[2])
	f.orders.set(hold[2], "paid")
	rebound, impact, err := second.Advance(ctx, f.snapshot(t, true))
	if err != nil || len(impact.Rebound) != 1 {
		t.Fatal(impact, err)
	}
	check(rebound, hold[2])
	f.receipts.set(hold[2], "no")
	last, _, err := rebound.Advance(ctx, f.snapshot(t, true))
	if err != nil || last.Verification().State != Refuted {
		t.Fatal(last, err)
	}
	check(last)
	check(first, hold[0], hold[1])
	check(second, hold[2])
	check(rebound, hold[2])
}

func TestDiscoveryRefreshBeforeRanking(t *testing.T) {
	f := fixture{memory{}, memory{}, memory{}}
	train, hold := keys(1, false)[0], keys(1, true)[0]
	f.orders.set(train, "train")
	f.orders.set(hold, "hold")
	planning := false
	m := Miner{"split", func(_ string, p []byte) (map[string]string, error) {
		fields := map[string]string{"state": "paid"}
		if string(p) == "train" {
			fields["flag"] = "yes"
		} else if planning {
			t.Fatal("decoded validation case")
		}
		return fields, nil
	}}
	s := f.snapshot(t, true)
	var inputs []RefreshInput
	for _, field := range []string{"missing", "flag"} {
		v, err := m.TestRule(t.Context(), f.store, s, Implication{Attribute{"orders", "state", "paid"}, Attribute{"orders", field, "yes"}}, Policy{1, 1})
		if err != nil {
			t.Fatal(err)
		}
		inputs = append(inputs, RefreshInput{m, v})
	}
	all, err := PlanRefreshAcross(t.Context(), inputs, 1)
	if err != nil || len(all) != 1 || all[0].Key != hold || len(all[0].Needs) != 2 {
		t.Fatal(all, err)
	}
	planning = true
	got, err := PlanDiscoveryRefreshAcross(t.Context(), inputs, 1)
	if err != nil || len(got) != 1 || got[0].Key != train || len(got[0].Needs) != 1 || got[0].Needs[0].Field != "missing" {
		t.Fatal(got, err)
	}
}
