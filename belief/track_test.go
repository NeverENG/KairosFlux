package belief

import (
	"context"
	"strings"
	"testing"

	"github.com/ChronoBrew/KairosFlux/evidence"
)

func TestTrackPreservesDisappearingRule(t *testing.T) {
	ctx := context.Background()
	f := fixture{memory{}, memory{}, memory{}}
	train, hold := keys(4, false), keys(1, true)
	for _, k := range append(train, hold...) {
		f.orders.set(k, "paid")
		f.receipts.set(k, "yes")
	}
	f.orders.set(train[3], "pending")
	f.receipts.set(train[3], "no")
	m := Miner{"1", func(_ string, b []byte) (map[string]string, error) {
		return map[string]string{"status": string(b)}, nil
	}}
	var ids []string
	run := func(want State) *Belief {
		t.Helper()
		snap := f.snapshot(t, true)
		out, err := m.Track(ctx, f.store, snap, "orders", Policy{2, 1}, 1, ids, nil)
		if err != nil || len(out) != 1 || out[0].Impact.After != want {
			t.Fatal(out, err)
		}
		b := out[0].Belief
		if len(ids) > 0 && b.ParentID() != ids[0] {
			t.Fatal("lost lineage")
		}
		ids = []string{b.ID()}
		return b
	}
	run(Supported)
	f.receipts.set(train[0], "no")
	rows, err := m.Discover(ctx, f.snapshot(t, true), "orders", 2)
	if err != nil || len(rows) != 0 {
		t.Fatal(rows, err)
	}
	b := run(Refuted)
	if w := b.Counterexamples(1); len(w) != 1 || w[0].Key != train[0] || len(w[0].Pins) != 2 {
		t.Fatal(w)
	}
	delete(f.receipts, train[1])
	f.receipts.set(train[0], "yes")
	run(Inconclusive)
	f.receipts.set(train[1], "yes")
	run(Supported)
	m.Revision = "2"
	if _, err := m.Track(ctx, f.store, f.snapshot(t, true), "orders", Policy{2, 1}, 1, ids, nil); err == nil {
		t.Fatal("reinterpreted old schema")
	}
}

type snapshotReads struct {
	memory
	counts map[string]int
}

func (a snapshotReads) GetVersion(key string, seq uint64) (evidence.Version, bool, error) {
	for id := range a.counts {
		if strings.HasSuffix(key, id) {
			a.counts[id]++
		}
	}
	return a.memory.GetVersion(key, seq)
}

func TestTrackSharesOnlyMatchingSnapshots(t *testing.T) {
	ctx := t.Context()
	f := fixture{memory{}, memory{}, memory{}}
	for i, k := range append(keys(4, false), keys(2, true)...) {
		value := []string{"yes", "no"}[i%2]
		f.orders.set(k, value)
		f.receipts.set(k, value)
	}
	m := Miner{"1", func(_ string, b []byte) (map[string]string, error) {
		return map[string]string{"status": string(b)}, nil
	}}
	p := Policy{2, 1}
	first := f.snapshot(t, true)
	rows, err := m.Track(ctx, f.store, first, "orders", p, 2, nil, nil)
	if err != nil || len(rows) != 2 {
		t.Fatal(rows, err)
	}
	ids := []string{rows[0].Belief.ID(), rows[1].Belief.ID()}
	k := keys(1, false)[0]
	f.receipts.set(k, "no")
	second := f.snapshot(t, true)
	a := snapshotReads{f.store, map[string]int{first.ID(): 0, second.ID(): 0}}
	next, err := m.Track(ctx, a, second, "orders", p, 2, ids, nil)
	if err != nil || len(next) != 2 || a.counts[first.ID()] != 1 {
		t.Fatal(a.counts, err)
	}
	if _, err := OpenOn(ctx, a, ids[0], second, m.Program()); err == nil {
		t.Fatal("accepted unrelated cut")
	}
	ids[1] = next[1].Belief.ID()
	a.counts = map[string]int{first.ID(): 0, second.ID(): 0}
	f.receipts.set(k, "yes")
	restored, err := m.Track(ctx, a, f.snapshot(t, true), "orders", p, 2, ids, nil)
	if err != nil || len(restored) != 2 || a.counts[first.ID()] != 1 || a.counts[second.ID()] != 1 {
		t.Fatal(a.counts, err)
	}
	for i, r := range restored {
		if r.Impact.After != Supported || r.Belief.ParentID() != ids[i] {
			t.Fatal(r)
		}
	}
}

func TestGapsFollowObservedFields(t *testing.T) {
	ctx := t.Context()
	f := fixture{memory{}, memory{}, memory{}}
	train := keys(3, false)
	for _, k := range train {
		f.orders.set(k, "paid:yes")
		f.receipts.set(k, "yes")
	}
	f.orders.set(train[2], "pending:no")
	f.receipts.set(train[2], "no")
	hold := keys(3, true)
	f.orders.set(hold[0], "?")
	f.orders.set(hold[1], "paid")
	f.orders.set(hold[2], "paid")
	f.receipts.set(hold[2], "?")
	m := Miner{"one", func(src string, b []byte) (map[string]string, error) {
		out := map[string]string{}
		if string(b) == "?" {
			return out, nil
		}
		if src == "orders" {
			x, y, ok := strings.Cut(string(b), ":")
			out["state"] = x
			if ok {
				out["flag"] = y
			}
		} else {
			out["flag"] = string(b)
		}
		return out, nil
	}}
	snap := f.snapshot(t, true)
	for _, source := range []string{"orders", "receipts"} {
		results, err := m.Track(ctx, f.store, snap, "orders", Policy{2, 1}, 1, nil, func(r Implication) bool {
			return r.If.Field == "state" && r.If.Value == "paid" && r.Then.Source == source
		})
		if err != nil || len(results) != 1 {
			t.Fatal(results, err)
		}
		b := results[0].Belief
		if b.ReadSourceAt("absent", "orders") || b.ReadSourceAt(train[2], "receipts") || !b.ReadSourceAt(train[2], "orders") {
			t.Fatal("unexpected reads for absent or outside key")
		}
		for i, key := range hold {
			// Unknown condition, absent outcome row, and missing outcome field.
			if !b.ReadSourceAt(key, "orders") || b.ReadSourceAt(key, "receipts") != (source == "receipts" && i > 0) {
				t.Fatal("wrong dependency for unknown", source, i)
			}
		}
		gaps, err := m.Gaps(ctx, b, 10)
		if err != nil || len(gaps) != 3 {
			t.Fatal(gaps, err)
		}
		for i, g := range gaps {
			if g.Witness.Key != hold[i] || !g.Witness.Validation || g.Witness.Verdict != Unknown {
				t.Fatal(g)
			}
			if i == 0 {
				if g.Source != "orders" || g.Field != "state" || len(g.Witness.Pins) != 1 {
					t.Fatal(g)
				}
			} else if g.Source != source || g.Field != "flag" {
				t.Fatal(g)
			}
			if (len(g.Witness.Missing) > 0) != (source == "receipts" && i == 1) {
				t.Fatal(g)
			}
		}
		if first, err := m.Gaps(ctx, b, 1); err != nil || len(first) != 1 || first[0].Witness.Key != hold[0] {
			t.Fatal(first, err)
		}
		other := m
		other.Revision = "two"
		if _, err := other.Gaps(ctx, b, 1); err == nil {
			t.Fatal("accepted changed schema")
		}
	}
}

func TestDiscoveryGapChanges(t *testing.T) {
	ctx := t.Context()
	for _, source := range []string{"orders", "receipts"} {
		t.Run(source, func(t *testing.T) {
			f := fixture{memory{}, memory{}, memory{}}
			k := keys(3, false)
			hold := keys(1, true)[0]
			f.orders.set(k[0], "?")
			f.orders.set(k[1], "paid")
			f.orders.set(k[2], "?")
			f.orders.set(hold, "?")
			m := Miner{"gap", func(_ string, raw []byte) (map[string]string, error) {
				if string(raw) == "paid" {
					return map[string]string{"state": "paid"}, nil
				}
				return nil, nil
			}}
			rule := Implication{Attribute{"orders", "state", "paid"}, Attribute{source, "flag", "yes"}}
			old, err := m.TestRule(ctx, f.store, f.snapshot(t, true), rule, Policy{1, 1})
			if err != nil {
				t.Fatal(err)
			}
			f.orders.set(k[0], "paid")
			f.orders.set(k[1], "?")
			f.orders.set(k[2], "??")
			f.orders.set(hold, "paid")
			next, impact, err := old.Advance(ctx, f.snapshot(t, true))
			if err != nil || len(impact.Changes) != 0 {
				t.Fatal(err, impact)
			}
			next, err = Open(ctx, f.store, next.ID(), m.Program())
			if err != nil {
				t.Fatal(err)
			}
			first, second := GapField{"orders", "state"}, GapField{source, "flag"}
			secondState := GapFieldUnavailable
			if source == "receipts" {
				secondState = GapRecordAbsent
			}
			got, err := m.DiscoveryGapChanges(ctx, old, next)
			if err != nil || len(got) != 2 || got[0] != (GapChange{k[0], first, second, GapFieldUnavailable, secondState}) || got[1] != (GapChange{k[1], second, first, secondState, GapFieldUnavailable}) {
				t.Fatal(got, err)
			}
			if _, err := m.DiscoveryGapChanges(ctx, next, old); err == nil {
				t.Fatal("accepted reverse lineage")
			}
		})
	}
}

func TestDiscoveryGapAvailability(t *testing.T) {
	ctx := t.Context()
	f := fixture{memory{}, memory{}, memory{}}
	k, held := keys(1, false)[0], keys(1, true)[0]
	for _, key := range []string{k, held} {
		f.orders.set(key, "paid")
	}
	m := Miner{"availability", func(source string, raw []byte) (map[string]string, error) {
		if source == "orders" {
			return map[string]string{"state": string(raw)}, nil
		}
		return nil, nil
	}}
	rule := Implication{Attribute{"orders", "state", "paid"}, Attribute{"receipts", "flag", "yes"}}
	old, err := m.TestRule(ctx, f.store, f.snapshot(t, false), rule, Policy{1, 1})
	if err != nil {
		t.Fatal(err)
	}
	check := func(complete bool, from, to GapAvailability) {
		t.Helper()
		next, impact, err := old.Advance(ctx, f.snapshot(t, complete))
		if err != nil || len(impact.Changes) != 0 {
			t.Fatal(err, impact)
		}
		next, err = Open(ctx, f.store, next.ID(), m.Program())
		if err != nil {
			t.Fatal(err)
		}
		got, err := m.DiscoveryGapChanges(ctx, old, next)
		if err != nil {
			t.Fatal(err)
		}
		field := GapField{"receipts", "flag"}
		if from == to {
			if len(got) != 0 {
				t.Fatal(got)
			}
		} else if len(got) != 1 || got[0] != (GapChange{k, field, field, from, to}) {
			t.Fatal(got)
		}
		old = next
	}
	check(true, GapRecordUnconfirmed, GapRecordAbsent)
	for _, key := range []string{k, held} {
		f.receipts.set(key, "{}")
	}
	check(true, GapRecordAbsent, GapFieldUnavailable)
	f.receipts.set(k, "other")
	check(false, GapFieldUnavailable, GapFieldUnavailable)
	delete(f.receipts, k)
	check(false, GapFieldUnavailable, GapRecordUnconfirmed)
}
