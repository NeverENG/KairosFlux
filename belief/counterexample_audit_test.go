package belief

import (
	"context"
	"errors"
	"testing"
)

func TestAuditCounterexamples(t *testing.T) {
	ctx := t.Context()
	f := fixture{memory{}, memory{}, memory{}}
	for _, validation := range []bool{false, true} {
		for i, k := range keys(5, validation) {
			f.orders.set(k, []string{"in", "in", "in", "out", "in"}[i])
			f.receipts.set(k, []string{"new", "neither", "missing", "new", "old"}[i])
		}
	}
	snap := f.snapshot(t, true)
	var proposed Miner
	var ruleToCheck Implication
	verify := func(old bool) *Belief {
		m := Miner{Revision: map[bool]string{true: "old", false: "new"}[old], Decode: func(source string, data []byte) (map[string]string, error) {
			value := string(data)
			if source == "orders" && old {
				value = "in"
			}
			if source == "receipts" && !old && value == "missing" {
				return nil, nil
			}
			return map[string]string{"value": value}, nil
		}}
		rule := Implication{Attribute{"orders", "value", "in"}, Attribute{"receipts", "value", m.Revision}}
		if !old {
			proposed, ruleToCheck = m, rule
		}
		b, err := m.TestRule(ctx, f.store, snap, rule, Policy{1, 1})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	prior, candidate := verify(true), verify(false)
	a, err := AuditCounterexamples(ctx, prior, candidate)
	want := Counts{Supports: 1, Contradicts: 1, Outside: 1, Unknown: 1}
	if err != nil || a.Discovery != want || a.Validation != want || a.IntroducedDiscovery != 1 || a.IntroducedValidation != 1 || a.Prior != prior.ID() || a.Candidate != candidate.ID() {
		t.Fatal(a, err)
	}
	reversed, err := AuditCounterexamples(ctx, candidate, prior)
	origins := CounterexampleOrigins{FromSupport: 1, FromUnknown: 1, FromOutside: 1}
	if err != nil || reversed.DiscoveryOrigins != origins || reversed.ValidationOrigins != origins || reversed.IntroducedDiscovery != 3 || reversed.IntroducedValidation != 3 {
		t.Fatal(reversed, err)
	}
	before := len(f.store)
	id := candidate.Hypothesis().ID()
	v, preview, err := proposed.PreviewAgainst(ctx, prior, ruleToCheck, candidate.Policy(), id)
	a.Candidate = ""
	if err != nil || v != candidate.Verification() || preview != a || len(f.store) != before {
		t.Fatal(v, preview, err)
	}
	if v, preview, err = proposed.PreviewAgainst(ctx, prior, ruleToCheck, candidate.Policy(), prior.Hypothesis().ID()); !errors.Is(err, ErrInvalid) || v != (Verification{}) || preview != (CounterexampleAudit{}) {
		t.Fatal(v, preview, err)
	}
	cases, err := proposed.PreviewCounterexamples(ctx, prior, ruleToCheck, id, 1)
	if err != nil || len(cases) != 5 {
		t.Fatal(cases, err)
	}
	for _, row := range cases {
		old, _ := prior.VerdictAt(row.Key)
		next, _ := candidate.VerdictAt(row.Key)
		if ValidationKey(row.Key) || row.Verdicts != (VerdictPair{Left: old, Right: next}) {
			t.Fatal(row)
		}
	}
	f.orders.set("new", "in")
	next, _, err := candidate.Advance(ctx, f.snapshot(t, true))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := AuditCounterexamples(ctx, prior, next); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := AuditCounterexamples(canceled, prior, candidate); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestAssessPolicy(t *testing.T) {
	f := fixture{memory{}, memory{}, memory{}}
	for _, k := range append(keys(2, false), keys(1, true)...) {
		f.orders.set(k, "paid")
		f.receipts.set(k, "yes")
	}
	m := Miner{"status", func(_ string, b []byte) (map[string]string, error) { return map[string]string{"v": string(b)}, nil }}
	rule := Implication{Attribute{"orders", "v", "paid"}, Attribute{"receipts", "v", "yes"}}
	verify := func(complete bool) *Belief {
		b, err := m.TestRule(t.Context(), f.store, f.snapshot(t, complete), rule, Policy{2, 2})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	check := func(b *Belief, want State) {
		receipt, policy, count := b.Receipt(), b.Policy(), len(f.store)
		v, err := b.AssessPolicy(Policy{1, 1})
		if err != nil || v.State != want || b.Receipt() != receipt || b.Policy() != policy || len(f.store) != count {
			t.Fatal(v, err)
		}
		if _, err := b.AssessPolicy(Policy{1, 0}); !errors.Is(err, ErrInvalid) {
			t.Fatal(err)
		}
	}
	check(verify(true), Supported)
	check(verify(false), Inconclusive)
	f.orders.set("gap", "paid")
	check(verify(true), Inconclusive)
	f.receipts.set("gap", "no")
	check(verify(true), Refuted)
}

func BenchmarkAuditNoPriorCounterexamples(b *testing.B) {
	_, _, prior, candidate := replayFixture(b, 10000)
	b.ReportAllocs()
	for b.Loop() {
		result, err := AuditCounterexamples(b.Context(), prior, candidate)
		if err != nil || result.IntroducedDiscovery != 0 {
			b.Fatal(result, err)
		}
	}
}

func TestAuditIntroducedWithoutPriorCounterexamples(t *testing.T) {
	f, _, l, r := replayFixture(t, 2)
	ctx := t.Context()
	f.receipts.set(keys(1, false)[0], "10")
	k := keys(1, true)[0]
	f.orders.set(k, "paid")
	f.receipts.set(k, "10")
	snap := f.snapshot(t, true)
	left, _, err := l.Advance(ctx, snap)
	if err != nil {
		t.Fatal(err)
	}
	right, _, err := r.Advance(ctx, snap)
	if err != nil {
		t.Fatal(err)
	}
	fresh, err := AuditCounterexamples(ctx, left, right)
	if err != nil || fresh.Discovery != (Counts{}) || fresh.Validation != (Counts{}) || fresh.IntroducedDiscovery != 1 || fresh.IntroducedValidation != 1 {
		t.Fatal(fresh, err)
	}
	if fresh.DiscoveryOrigins != (CounterexampleOrigins{FromSupport: 1}) || fresh.ValidationOrigins != fresh.DiscoveryOrigins {
		t.Fatal(fresh)
	}
	same, err := AuditCounterexamples(ctx, right, right)
	if err != nil || same.Discovery.Contradicts != 1 || same.Validation.Contradicts != 1 || same.IntroducedDiscovery != 0 || same.IntroducedValidation != 0 {
		t.Fatal(same, err)
	}
}

func TestPreviewRule(t *testing.T) {
	f := fixture{memory{}, memory{}, memory{}}
	for _, k := range append(keys(2, false), keys(1, true)...) {
		f.orders.set(k, "paid")
		f.receipts.set(k, "yes")
	}
	f.orders.set(keys(3, false)[2], "paid")
	f.receipts.set(keys(1, true)[0], "no")
	snap := f.snapshot(t, true)
	calls := 0
	m := Miner{"status", func(_ string, b []byte) (map[string]string, error) {
		calls++
		return map[string]string{"v": string(b)}, nil
	}}
	rule := Implication{Attribute{"orders", "v", "paid"}, Attribute{"receipts", "v", "yes"}}
	policy := Policy{1, 1}
	b, err := m.TestRule(t.Context(), f.store, snap, rule, policy)
	if err != nil {
		t.Fatal(err)
	}
	id := b.Hypothesis().ID()
	got, err := m.PreviewRule(t.Context(), snap, rule, policy, id)
	if err != nil || got != b.Verification() || got.Validation.Contradicts != 1 || got.Discovery.Unknown != 1 {
		t.Fatal(got, err)
	}
	calls = 0
	m.Revision = "changed"
	if got, err = m.PreviewRule(t.Context(), snap, rule, policy, id); !errors.Is(err, ErrInvalid) || calls != 0 || got != (Verification{}) {
		t.Fatal(got, err, calls)
	}
}

func TestAuditIntroducedFromUnobservedCases(t *testing.T) {
	f := fixture{memory{}, memory{}, memory{}}
	for _, validation := range []bool{false, true} {
		k := keys(1, validation)[0]
		f.orders.set(k, "paid")
		f.receipts.set(k, "no")
	}
	snap := f.snapshot(t, true)
	rule := Implication{Attribute{"orders", "state", "paid"}, Attribute{"receipts", "flag", "yes"}}
	m := Miner{"partial", func(source string, data []byte) (map[string]string, error) {
		if source == "receipts" {
			return nil, nil
		}
		return map[string]string{"state": string(data)}, nil
	}}
	old, err := m.TestRule(t.Context(), f.store, snap, rule, Policy{1, 1})
	if err != nil {
		t.Fatal(err)
	}
	m = Miner{"complete", func(_ string, data []byte) (map[string]string, error) {
		return map[string]string{"state": string(data), "flag": string(data)}, nil
	}}
	current, err := m.TestRule(t.Context(), f.store, snap, rule, Policy{1, 1})
	if err != nil {
		t.Fatal(err)
	}
	audit, err := AuditCounterexamples(t.Context(), old, current)
	if err != nil || audit.DiscoveryOrigins != (CounterexampleOrigins{FromUnknown: 1}) || audit.ValidationOrigins != audit.DiscoveryOrigins {
		t.Fatal(audit, err)
	}
}

func TestPreviewCounterexampleLimit(t *testing.T) {
	f := fixture{memory{}, memory{}, memory{}}
	for _, k := range keys(4, false) {
		f.orders.set(k, "paid")
		f.receipts.set(k, "no")
	}
	for _, k := range keys(3, true) {
		f.orders.set(k, "holdout")
		f.receipts.set(k, "holdout")
	}
	s := f.snapshot(t, true)
	m := Miner{"state", func(_ string, data []byte) (map[string]string, error) {
		return map[string]string{"v": string(data)}, nil
	}}
	rule := Implication{Attribute{"orders", "v", "paid"}, Attribute{"receipts", "v", "yes"}}
	b, err := m.TestRule(t.Context(), f.store, s, rule, Policy{1, 1})
	if err != nil {
		t.Fatal(err)
	}
	decode := m.Decode
	m.Decode = func(source string, data []byte) (map[string]string, error) {
		if string(data) == "holdout" {
			t.Fatal("decoded validation row")
		}
		return decode(source, data)
	}
	id := b.Hypothesis().ID()
	rows, err := m.PreviewCounterexamples(t.Context(), b, rule, id, 2)
	if err != nil || len(rows) != 2 || rows[0].Key >= rows[1].Key {
		t.Fatal(rows, err)
	}
	if got, err := m.PreviewCounterexamples(t.Context(), b, rule, id, 0); !errors.Is(err, ErrInvalid) || got != nil {
		t.Fatal(got, err)
	}
	calls := 0
	m.Decode = func(source string, data []byte) (map[string]string, error) {
		calls++
		if calls == 3 {
			return nil, ErrInvalid
		}
		return decode(source, data)
	}
	if got, err := m.PreviewCounterexamples(t.Context(), b, rule, id, 1); !errors.Is(err, ErrInvalid) || got != nil {
		t.Fatal(got, err)
	}
}

func TestPreviewEvidence(t *testing.T) {
	f := fixture{memory{}, memory{}, memory{}}
	k := keys(3, false)
	hold := keys(1, true)[0]
	f.orders.set(k[0], "paid")
	f.receipts.set(k[0], "no")
	f.orders.set(k[1], "paid")
	f.orders.set(k[2], "outside")
	f.orders.set(hold, "holdout")
	s := f.snapshot(t, true)
	m := Miner{"state", func(_ string, data []byte) (map[string]string, error) {
		return map[string]string{"v": string(data)}, nil
	}}
	rule := Implication{Attribute{"orders", "v", "paid"}, Attribute{"receipts", "v", "yes"}}
	b, err := m.TestRule(t.Context(), f.store, s, rule, Policy{1, 1})
	if err != nil {
		t.Fatal(err)
	}
	id := b.Hypothesis().ID()
	decode := m.Decode
	calls, size := 0, len(f.store)
	m.Decode = func(source string, data []byte) (map[string]string, error) { calls++; return decode(source, data) }
	rows, err := m.PreviewEvidence(t.Context(), b, rule, id, []string{k[1], k[0], k[1]})
	if err != nil || len(rows) != 3 || calls != 3 || rows[0].Candidate.Verdict != Unknown || rows[0].Candidate.Missing[0] != "receipts" || rows[1].Candidate.Verdict != Contradicts {
		t.Fatalf("rows=%+v calls=%d err=%v", rows, calls, err)
	}
	rows[0].Candidate.Pins[0].Key = "changed"
	rows[0].Candidate.Missing[0] = "changed"
	for _, w := range []Witness{rows[2].Candidate, rows[0].Reference} {
		if w.Pins[0].Key != k[1] || w.Missing[0] != "receipts" {
			t.Fatal("shared witness slices")
		}
	}
	for _, bad := range [][]string{nil, {k[0], hold}, {k[0], "absent"}} {
		if got, err := m.PreviewEvidence(t.Context(), b, rule, id, bad); got != nil || !errors.Is(err, ErrInvalid) {
			t.Fatalf("accepted %v: %v", bad, err)
		}
	}
	if got, err := m.PreviewEvidence(t.Context(), b, rule, "wrong", k); got != nil || err == nil {
		t.Fatal("accepted wrong hypothesis")
	}
	if calls != 3 || len(f.store) != size {
		t.Fatal("unexpected decoding or writes")
	}
}

func TestPreviewGaps(t *testing.T) {
	ctx := t.Context()
	f := fixture{memory{}, memory{}, memory{}}
	k := keys(6, false)
	for i, v := range []string{"paid", "paid", "paid", "missing", "outside", "paid"} {
		f.orders.set(k[i], v)
	}
	f.receipts.set(k[2], "missing")
	f.receipts.set(k[5], "")
	f.orders.set(keys(1, true)[0], "holdout")
	s := f.snapshot(t, true)
	m := Miner{"v", func(_ string, data []byte) (map[string]string, error) {
		if string(data) == "missing" {
			return nil, nil
		}
		return map[string]string{"v": string(data), "old": "ok"}, nil
	}}
	rule := Implication{Attribute{"orders", "v", "paid"}, Attribute{"orders", "old", "ok"}}
	prior, err := m.TestRule(ctx, f.store, s, rule, Policy{1, 1})
	if err != nil {
		t.Fatal(err)
	}
	decode := m.Decode
	calls := 0
	m.Decode = func(source string, data []byte) (map[string]string, error) {
		if string(data) == "holdout" {
			t.Fatal("holdout decoded")
		}
		calls++
		return decode(source, data)
	}
	rule.Then = Attribute{"receipts", "v", "yes"}
	p, err := m.explicitRule(s, rule)
	if err != nil {
		t.Fatal(err)
	}
	id := p.Hypothesis.ID()
	got, err := m.PreviewGaps(ctx, prior, rule, id, 1)
	if err != nil || len(got) != 3 || calls != 8 {
		t.Fatal(got, calls, err)
	}
	for i, want := range []CandidateGap{
		{GapField{"receipts", "v"}, Supports, true, 2, k[:1]},
		{GapField{"receipts", "v"}, Supports, false, 1, k[2:3]},
		{GapField{"orders", "v"}, Unknown, false, 1, k[3:4]},
	} {
		g := got[i]
		if g.Field != want.Field || g.Reference != want.Reference || g.MissingRecord != want.MissingRecord || g.Count != want.Count || len(g.Keys) != 1 || g.Keys[0] != want.Keys[0] {
			t.Fatal(g, want)
		}
	}
	if rows, err := m.PreviewGaps(ctx, prior, rule, id, 0); rows != nil || !errors.Is(err, ErrInvalid) {
		t.Fatal(rows, err)
	}
	rule.Then = Attribute{"orders", "another", "yes"}
	p, err = m.explicitRule(s, rule)
	if err != nil {
		t.Fatal(err)
	}
	calls = 0
	got, err = m.PreviewGaps(ctx, prior, rule, p.Hypothesis.ID(), 2)
	if err != nil || len(got) != 2 || got[0].Field.Field != "another" || got[0].Count != 4 || got[1].Field.Field != "v" || calls != 6 {
		t.Fatal(got, calls, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	m.Decode = func(source string, data []byte) (map[string]string, error) { cancel(); return decode(source, data) }
	if rows, err := m.PreviewGaps(canceled, prior, rule, p.Hypothesis.ID(), 1); rows != nil || !errors.Is(err, context.Canceled) {
		t.Fatal(rows, err)
	}
}

func TestPreviewImpact(t *testing.T) {
	ctx := t.Context()
	f := fixture{memory{}, memory{}, memory{}}
	k := keys(8, false)
	hold := keys(1, true)[0]
	for i, v := range []string{"01", "11", "11", "11", "11", "11", "10"} {
		f.orders.set(k[i], "paid")
		f.receipts.set(k[i], v)
	}
	m := Miner{"state", func(_ string, data []byte) (map[string]string, error) {
		a := map[string]string{"v": string(data), "old": string(data[:1])}
		if len(data) > 1 {
			a["new"] = string(data[1:])
		}
		return a, nil
	}}
	r := Implication{Attribute{"orders", "v", "paid"}, Attribute{"receipts", "old", "1"}}
	first, err := m.TestRule(ctx, f.store, f.snapshot(t, true), r, Policy{1, 1})
	if err != nil {
		t.Fatal(err)
	}
	// The first failure persists. Three more enter from prior support,
	// one enters with a new key, and one is reserved for validation.
	f.receipts.set(k[1], "01")
	f.receipts.set(k[2], "0")
	f.receipts.set(k[3], "00")
	f.orders.set(k[7], "paid")
	f.receipts.set(k[7], "01")
	f.orders.set(hold, "paid")
	f.receipts.set(hold, "01")
	s := f.snapshot(t, true)
	ref, _, err := first.Advance(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	r.Then.Field = "new"
	p, err := m.explicitRule(s, r)
	if err != nil {
		t.Fatal(err)
	}
	id := p.Hypothesis.ID()
	size := len(f.store)
	decode, calls := m.Decode, 0
	m.Decode = func(source string, data []byte) (map[string]string, error) { calls++; return decode(source, data) }
	result, err := m.PreviewImpact(ctx, ref, r, id, 1)
	if err != nil || result.FromSnapshot != first.SnapshotID() || result.Snapshot != s.ID() ||
		result.NewFailures != (Counts{Supports: 2, Contradicts: 1, Unknown: 1}) ||
		result.PriorSupport != (Counts{Supports: 2, Contradicts: 1}) ||
		len(result.Samples) != 5 || calls != 2*(len(k)-1) || size != len(f.store) {
		t.Fatal(result, calls, err)
	}
	for i, j := range []int{1, 2, 3, 4, 6} {
		sample := result.Samples[i]
		if sample.Key != k[j] {
			t.Fatal(sample)
		}
	}
	if _, err := m.PreviewImpact(ctx, first, r, id, 1); !errors.Is(err, ErrInvalid) {
		t.Fatal("accepted missing parent", err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := m.PreviewImpact(canceled, ref, r, id, 1); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
