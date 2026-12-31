package belief

import (
	"slices"
	"testing"
)

func TestImpactReportsCaseCorrections(t *testing.T) {
	ctx := t.Context()
	f := fixture{memory{}, memory{}, memory{}}
	train, hold := keys(3, false), keys(6, true)
	for _, k := range train {
		f.orders.set(k, "paid")
		f.receipts.set(k, "yes")
	}
	f.orders.set(train[2], "pending")
	f.receipts.set(train[2], "no")
	for _, k := range hold[:5] {
		f.orders.set(k, "paid")
	}
	f.receipts.set(hold[0], "no")
	f.receipts.set(hold[1], "yes")
	f.receipts.set(hold[3], "yes")
	f.receipts.set(hold[4], "no")
	m := Miner{"one", func(_ string, b []byte) (map[string]string, error) {
		return map[string]string{"status": string(b)}, nil
	}}
	rows, err := m.Track(ctx, f.store, f.snapshot(t, true), "orders", Policy{2, 1}, 1, nil, nil)
	if err != nil || len(rows) != 1 {
		t.Fatal(rows, err)
	}
	first := rows[0].Belief
	f.receipts.set(hold[0], "yes")
	delete(f.receipts, hold[1])
	f.receipts.set(hold[2], "no")
	delete(f.orders, hold[3])
	f.receipts.set(hold[4], "still no")
	f.orders.set(hold[5], "pending")
	f.orders.set(train[0], "paid")
	next, impact, err := first.Advance(ctx, f.snapshot(t, true))
	if err != nil {
		t.Fatal(err)
	}
	want := []VerdictChange{
		{hold[0], Contradicts, Supports},
		{hold[1], Supports, Unknown},
		{hold[2], Unknown, Contradicts},
		{hold[3], Supports, ""},
		{hold[5], "", Outside},
	}
	if impact.Before != Refuted || impact.After != Refuted || !slices.Equal(impact.Changes, want) || !slices.Contains(impact.Checked, hold[4]) || !slices.Contains(impact.Rebound, train[0]) {
		t.Fatal(impact)
	}
	prev, ok, err := next.Previous(ctx)
	if err != nil || !ok || prev.ID() != first.ID() {
		t.Fatal(prev, err)
	}
	if got, ok, err := next.PreviousOn(ctx, next); err != ErrInvalid || ok || got != nil {
		t.Fatal("accepted wrong evidence", got, err)
	}
	if got, ok, err := next.PreviousOn(ctx, &Belief{}); err != ErrInvalid || ok || got != nil {
		t.Fatal("accepted empty peer", got, err)
	}
	if got, ok, err := next.PreviousOn(ctx, first); err != nil || !ok || got.ID() != prev.ID() {
		t.Fatal("shared evidence changed parent", got, err)
	}
	for _, c := range impact.Changes {
		old, oldOK := prev.Explain(c.Key)
		now, nowOK := next.Explain(c.Key)
		if oldOK != (c.Before != "") || nowOK != (c.After != "") || old.Verdict != c.Before || now.Verdict != c.After {
			t.Fatal(c, old, now)
		}
	}
	_, unchanged, err := next.Advance(ctx, f.snapshot(t, true))
	if err != nil || len(unchanged.Changes) > 0 {
		t.Fatal(unchanged, err)
	}
}
