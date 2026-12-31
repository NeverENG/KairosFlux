package belief

import (
	"context"
	"errors"
	"slices"
	"testing"
)

func TestCompareReplays(t *testing.T) {
	ctx := t.Context()
	f := fixture{memory{}, memory{}, memory{}}
	for _, k := range []string{"flip", "gap", "gone", "same", "outside", "join", "missing", "both"} {
		f.orders.set(k, "paid")
		if k != "gap" {
			f.receipts.set(k, "yes")
		}
	}
	s := f.snapshot(t, true)
	m := Miner{"v1", func(_ string, b []byte) (map[string]string, error) { return map[string]string{"value": string(b)}, nil }}
	verify := func(want string) *Belief {
		b, err := m.TestRule(ctx, f.store, s, Implication{Attribute{"orders", "value", "paid"}, Attribute{"receipts", "value", want}}, Policy{1, 1})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	a, b := verify("yes"), verify("no")
	f.receipts.set("flip", "no")
	f.receipts.set("gap", "yes")
	delete(f.orders, "gone")
	f.orders.set("outside", "pending")
	f.receipts.set("join", "other")
	delete(f.receipts, "missing")
	f.orders.set("new", "paid")
	f.receipts.set("new", "no")
	f.receipts.set("both", "yes")
	next := f.snapshot(t, true)
	l, _, err := a.Advance(ctx, next)
	if err != nil {
		t.Fatal(err)
	}
	r, _, err := b.Advance(ctx, next)
	if err != nil {
		t.Fatal(err)
	}
	got, err := CompareReplays(ctx, a, b, l, r)
	if err != nil {
		t.Fatal(err)
	}
	yes, no := VerdictPair{Supports, Contradicts}, VerdictPair{Contradicts, Supports}
	unknown := VerdictPair{Unknown, Unknown}
	want := []DivergenceChange{
		{"flip", yes, no}, {"gap", unknown, yes}, {"gone", yes, VerdictPair{}},
		{"join", yes, VerdictPair{Contradicts, Contradicts}}, {"missing", yes, unknown},
		{"new", VerdictPair{}, no}, {"outside", yes, VerdictPair{Outside, Outside}},
	}
	if !slices.Equal(got, want) {
		t.Fatal(got)
	}
	for _, p := range []VerdictPair{{Supports, Unknown}, {Outside, Contradicts}, {Contradicts, Contradicts}, {}} {
		if p.Opposed() {
			t.Fatal(p)
		}
	}
	if !yes.Opposed() || !no.Opposed() {
		t.Fatal("missed opposition")
	}
	if _, err := CompareReplays(ctx, a, b, r, l); !errors.Is(err, ErrInvalid) {
		t.Fatal("swapped parents", err)
	}
	if _, err := CompareReplays(ctx, a, b, l, b); !errors.Is(err, ErrInvalid) {
		t.Fatal("different cuts", err)
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := CompareReplays(cancelCtx, a, b, l, r); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func replayFixture(t testing.TB, n int) (fixture, Miner, *Belief, *Belief) {
	t.Helper()
	f := fixture{memory{}, memory{}, memory{}}
	for _, k := range keys(n, false) {
		f.orders.set(k, "paid")
		f.receipts.set(k, "11")
	}
	m := Miner{"flags", func(source string, b []byte) (map[string]string, error) {
		if source == "orders" {
			return map[string]string{"state": string(b)}, nil
		}
		return map[string]string{"left": string(b[:1]), "right": string(b[1:])}, nil
	}}
	s := f.snapshot(t, true)
	verify := func(field string) *Belief {
		b, err := m.TestRule(t.Context(), f.store, s, Implication{Attribute{"orders", "state", "paid"}, Attribute{"receipts", field, "1"}}, Policy{1, 1})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	return f, m, verify("left"), verify("right")
}

func TestReplayIndexRecovery(t *testing.T) {
	ctx := t.Context()
	f, m, a, b := replayFixture(t, 20)
	ks := keys(5, false)
	for i := 1; i <= checkpointInterval+1; i++ {
		// Three distinct keys, one changed on both sides. Rewriting the
		// same values on later rounds should yield a known empty index.
		if i == 1 || i == checkpointInterval {
			val := []string{"01", "10", "00"}
			if i > 1 {
				val = []string{"11", "11", "11"}
			}
			for j, v := range val {
				f.receipts.set(ks[j], v)
			}
		} else {
			f.receipts.set(ks[3], "11")
		}
		s := f.snapshot(t, true)
		advance := func(old *Belief) (*Belief, *Belief) {
			child, impact, err := old.Advance(ctx, s)
			if err != nil {
				t.Fatal(err)
			}
			clear(impact.Changes)
			restored, err := Open(ctx, f.store, child.ID(), m.Program())
			if err != nil {
				t.Fatal(err)
			}
			if child.changed == nil || (restored.changed == nil) != (i == checkpointInterval) {
				t.Fatal(i, child.changed, restored.changed)
			}
			if i != checkpointInterval && !slices.Equal(child.changed, restored.changed) {
				t.Fatal(i, child.changed, restored.changed)
			}
			return child, restored
		}
		l, lr := advance(a)
		r, rr := advance(b)
		live, err := CompareReplays(ctx, a, b, l, r)
		if err != nil {
			t.Fatal(err)
		}
		reopened, err := CompareReplays(ctx, a, b, lr, rr)
		if err != nil {
			t.Fatal(err)
		}
		full := *l
		full.changed = nil
		reference, err := CompareReplays(ctx, a, b, &full, r)
		if err != nil || !slices.Equal(live, reference) || !slices.Equal(reopened, reference) {
			t.Fatal(i, err, live, reopened, reference)
		}
		updates, err := DiscoveryCounterexamples(ctx, a, b, &full, r)
		if err != nil {
			t.Fatal(err)
		}
		for _, pair := range [][2]*Belief{{l, r}, {lr, rr}, {&full, r}} {
			delta, err := CompareReplayDelta(ctx, a, b, pair[0], pair[1])
			if err != nil || !slices.Equal(delta.Divergences, reference) || !slices.Equal(delta.Counterexamples, updates) {
				t.Fatal(i, err, delta)
			}
		}
		if (i == 1 || i == checkpointInterval) && len(updates) != 3 {
			t.Fatal("joint case missing", updates)
		}
		if i == 1 || i == checkpointInterval {
			if len(live) != 2 || live[0].Key != ks[0] || live[1].Key != ks[1] {
				t.Fatal(live)
			}
		} else if len(live) != 0 {
			t.Fatal(i, live)
		}
		a, b = lr, rr
	}
}

func BenchmarkCompareReplays(b *testing.B) {
	f, _, left, right := replayFixture(b, 10000)
	f.receipts.set(keys(1, false)[0], "01")
	s := f.snapshot(b, true)
	l, _, err := left.Advance(b.Context(), s)
	if err != nil {
		b.Fatal(err)
	}
	r, _, err := right.Advance(b.Context(), s)
	if err != nil {
		b.Fatal(err)
	}
	for _, mode := range []string{"delta", "scan"} {
		b.Run(mode, func(b *testing.B) {
			next := *l
			if mode == "scan" {
				next.changed = nil
			}
			b.ReportAllocs()
			for b.Loop() {
				d, err := CompareReplays(b.Context(), left, right, &next, r)
				if err != nil || len(d) != 1 {
					b.Fatal(err, d)
				}
			}
		})
	}
}

func TestDiscoveryCounterexamples(t *testing.T) {
	ctx := t.Context()
	f, _, a, b := replayFixture(t, 5)
	ks := keys(5, false)
	hold := keys(1, true)[0]
	f.orders.set(hold, "paid")
	for _, k := range append(ks, hold) {
		f.receipts.set(k, "00")
	}
	advance := func(l, r *Belief, complete bool) (*Belief, *Belief, []CounterexampleUpdate) {
		t.Helper()
		cut := f.snapshot(t, complete)
		x, dx, err := l.Advance(ctx, cut)
		if err != nil {
			t.Fatal(err)
		}
		y, dy, err := r.Advance(ctx, cut)
		if err != nil {
			t.Fatal(err)
		}
		clear(dx.Changes)
		clear(dy.Changes)
		updates, err := DiscoveryCounterexamples(ctx, l, r, x, y)
		if err != nil {
			t.Fatal(err)
		}
		return x, y, updates
	}
	x, y, updates := advance(a, b, true)
	if len(updates) != len(ks) {
		t.Fatal(updates)
	}
	fail := VerdictPair{Contradicts, Contradicts}
	for i, u := range updates {
		if u.Key != ks[i] || u.After != fail || u.Before != (VerdictPair{Supports, Supports}) {
			t.Fatal(u)
		}
	}
	if changed, err := CompareReplays(ctx, a, b, x, y); err != nil || len(changed) != 0 {
		t.Fatal(changed, err)
	}
	f.receipts.set(ks[0], "11")
	f.receipts.set(ks[1], "10")
	delete(f.receipts, ks[2])
	delete(f.orders, ks[3])
	f.orders.set(ks[4], "pending")
	for _, complete := range []bool{true, false} {
		_, _, got := advance(x, y, complete)
		want := []VerdictPair{{Supports, Supports}, {Supports, Contradicts}, {Unknown, Unknown}, {}, {Outside, Outside}}
		if len(got) != len(want) {
			t.Fatal(got)
		}
		for i, u := range got {
			if u.Key != ks[i] || u.Before != fail || u.After != want[i] || u.UnconfirmedAbsence != (i == 3 && !complete) {
				t.Fatal(i, u)
			}
		}
	}
	if _, err := DiscoveryCounterexamples(ctx, a, b, y, x); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
}

func BenchmarkReplayDelta(b *testing.B) {
	f, _, left, right := replayFixture(b, 10000)
	for i, k := range keys(1000, false) {
		f.receipts.set(k, []string{"01", "10", "00"}[i%3])
	}
	cut := f.snapshot(b, true)
	l, _, err := left.Advance(b.Context(), cut)
	if err != nil {
		b.Fatal(err)
	}
	r, _, err := right.Advance(b.Context(), cut)
	if err != nil {
		b.Fatal(err)
	}
	for _, mode := range []string{"delta", "scan"} {
		next := *l
		if mode == "scan" {
			next.changed = nil
		}
		b.Run(mode+"/separate", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				d, err := CompareReplays(b.Context(), left, right, &next, r)
				if err != nil || len(d) != 667 {
					b.Fatal(err, len(d))
				}
				c, err := DiscoveryCounterexamples(b.Context(), left, right, &next, r)
				if err != nil || len(c) != 1000 {
					b.Fatal(err, len(c))
				}
			}
		})
		b.Run(mode+"/combined", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				d, err := CompareReplayDelta(b.Context(), left, right, &next, r)
				if err != nil || len(d.Divergences) != 667 || len(d.Counterexamples) != 1000 {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestDiscoveryUnknownChanges(t *testing.T) {
	ctx := t.Context()
	f, _, a, b := replayFixture(t, 6)
	k := keys(6, false)
	hold := keys(1, true)[0]
	f.orders.set(hold, "paid")
	for _, id := range k[:4] {
		delete(f.receipts, id)
	}
	advance := func(left, right *Belief, complete bool) (*Belief, *Belief, DiscoveryDelta) {
		t.Helper()
		cut := f.snapshot(t, complete)
		x, _, err := left.Advance(ctx, cut)
		if err != nil {
			t.Fatal(err)
		}
		y, _, err := right.Advance(ctx, cut)
		if err != nil {
			t.Fatal(err)
		}
		d, err := CompareDiscovery(ctx, left, right, x, y)
		if err != nil {
			t.Fatal(err)
		}
		full := *x
		full.changed = nil
		slow, err := CompareDiscovery(ctx, left, right, &full, y)
		if err != nil || !slices.Equal(slow.UnknownChanges, d.UnknownChanges) || !slices.Equal(slow.Counterexamples, d.Counterexamples) {
			t.Fatal(slow, d, err)
		}
		return x, y, d
	}
	x, y, d := advance(a, b, true)
	if len(d.UnknownChanges) != 4 || len(d.Counterexamples) != 0 {
		t.Fatal(d)
	}
	f.receipts.set(k[0], "11")
	f.receipts.set(k[1], "01")
	delete(f.orders, k[2])
	f.orders.set(k[3], "pending")
	f.receipts.set(hold, "11")
	_, _, d = advance(x, y, false)
	u := VerdictPair{Unknown, Unknown}
	want := []UnknownUpdate{
		{k[0], u, VerdictPair{Supports, Supports}, false},
		{k[2], u, VerdictPair{}, true},
		{k[3], u, VerdictPair{Outside, Outside}, false},
	}
	if !slices.Equal(d.UnknownChanges, want) || len(d.Counterexamples) != 1 || d.Counterexamples[0].Key != k[1] {
		t.Fatal(d)
	}
}
