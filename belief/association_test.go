package belief

import (
	"context"
	"errors"
	"math"
	"reflect"
	"testing"
)

func TestAssociationsSeparateExceptions(t *testing.T) {
	ctx := t.Context()
	f := fixture{memory{}, memory{}, memory{}}
	train := keys(8, false)
	for i, k := range train {
		a, b := "false", "false"
		if i < 3 || i == 6 {
			a = "true"
		}
		if i < 2 || i == 3 || i == 7 {
			b = "true"
		}
		if i != 7 {
			f.orders.set(k, a)
		} else {
			f.orders.set(k, "missing")
		}
		if i != 6 {
			f.receipts.set(k, b)
		}
	}
	hold := keys(1, true)[0]
	f.orders.set(hold, "true")
	f.receipts.set(hold, "hidden")
	discovery := true
	m := Miner{"one", func(source string, data []byte) (map[string]string, error) {
		v := string(data)
		if v == "hidden" {
			if discovery {
				t.Fatal("read holdout")
			}
			v = "false"
		}
		if v == "missing" {
			return nil, nil
		}
		return map[string]string{"flag": v, "constant": "true"}, nil
	}}
	s := f.snapshot(t, true)
	rows, err := m.Associations(ctx, s, "orders", "receipts", 2, 4)
	if err != nil || len(rows) != 1 {
		t.Fatal(rows, err)
	}
	seen := map[string]bool{}
	observed, err := m.ObserveContrasts(ctx, s, "orders", "receipts", 2, 4, func(key string, fields map[string]string) {
		if ValidationKey(key) || seen[key] || (fields == nil) != (key == train[6]) {
			t.Fatal("unexpected discovery case", key, fields)
		}
		seen[key] = true
	})
	if err != nil || len(seen) != len(train) || len(observed) != 1 || observed[0].With.Rule != rows[0].With.Rule {
		t.Fatal(observed, err)
	}
	clear(seen)
	aligned, err := m.ObserveAlignedContrasts(ctx, s, "orders", "receipts", 2, 4, func(key string, left, right map[string]string) {
		if ValidationKey(key) || seen[key] || (right == nil) != (key == train[6]) || (left == nil) != (key == train[7]) {
			t.Fatal("unexpected aligned case", key)
		}
		seen[key] = true
	})
	if err != nil || len(seen) != len(train) || len(aligned) != 1 || aligned[0].With.Rule != rows[0].With.Rule {
		t.Fatal(aligned, err)
	}
	a := rows[0]
	if a.With.Support != 2 || a.WithMisses != 1 || a.Without.Support != 1 || a.WithoutMisses != 2 || a.Unobserved != 2 || a.Difference() != 1.0/3 {
		t.Fatal(a)
	}
	if out, err := m.Associations(ctx, s, "orders", "receipts", 2, 3); !errors.Is(err, ErrPairLimit) || out != nil {
		t.Fatal(out, err)
	}
	if out, err := m.Associations(ctx, s, "orders", "receipts", 3, 4); err != nil || len(out) != 0 {
		t.Fatal(out, err)
	}
	f.receipts.set(train[6], "mixed")
	if out, err := m.Associations(ctx, f.snapshot(t, true), "orders", "receipts", 2, 4); err != nil || len(out) != 0 {
		t.Fatal("mixed field passed", out, err)
	}
	discovery = false
	b, err := Verify(ctx, f.store, s, a.With.Hypothesis, m.Program(), Policy{2, 1})
	if err != nil || b.result.State != Refuted || b.result.Discovery.Unknown != 2 || b.result.Validation.Contradicts != 1 {
		t.Fatal(b, err)
	}
	f.receipts.set(train[2], "true")
	f.receipts.set(train[6], "true")
	f.orders.set(train[7], "false")
	f.receipts.set(hold, "true")
	next, impact, err := b.Advance(ctx, f.snapshot(t, true))
	if err != nil || impact.Before != Refuted || impact.After != Supported || next.ParentID() != b.ID() {
		t.Fatal(impact, err)
	}
}

// Cross-check the search against a linear enumeration of additional hits.
// The unobserved population also contains rows outside the control cohort.
func TestControlSensitivity(t *testing.T) {
	for hit := 1; hit <= 5; hit++ {
		for miss := 0; miss <= 5; miss++ {
			for yes := 0; yes <= 5; yes++ {
				for no := 1; no <= 5; no++ {
					if hit*no <= yes*miss {
						continue
					}
					for unknown := 0; unknown <= 8; unknown++ {
						a := Association{With: Proposal{Support: hit}, WithMisses: miss, Without: Proposal{Support: yes}, WithoutMisses: no, Unobserved: unknown + 3}
						got, err := a.ControlSensitivity(unknown)
						want := ControlSensitivity{
							Unknown:       unknown,
							MinDifference: float64(hit)/float64(hit+miss) - float64(yes+unknown)/float64(yes+no+unknown),
							MaxDifference: float64(hit)/float64(hit+miss) - float64(yes)/float64(yes+no+unknown),
						}
						for k := 1; k <= unknown; k++ {
							if hit*no <= (yes+k)*miss {
								want.HitsToNeutralize = k
								break
							}
						}
						if err != nil || got != want {
							t.Fatalf("association=%+v got=%+v want=%+v err=%v", a, got, want, err)
						}
					}
				}
			}
		}
	}
}

func TestControlSensitivityInvalid(t *testing.T) {
	a := Association{With: Proposal{Support: 2}, WithMisses: 1, Without: Proposal{Support: 1}, WithoutMisses: 1, Unobserved: 2}
	for _, n := range []int{-1, 3} {
		if _, err := a.ControlSensitivity(n); !errors.Is(err, ErrInvalid) {
			t.Fatal(n, err)
		}
	}
	for _, change := range []func(*Association){
		func(b *Association) { b.WithMisses = 2 },
		func(b *Association) { b.WithoutMisses = 0 },
		func(b *Association) { b.With.Support = math.MaxInt },
		func(b *Association) { b.WithoutMisses = math.MaxInt - 1 },
	} {
		b := a
		change(&b)
		if _, err := b.ControlSensitivity(1); !errors.Is(err, ErrInvalid) {
			t.Fatal(b, err)
		}
	}
}

func TestPlanControlChallenge(t *testing.T) {
	ctx := t.Context()
	f := fixture{memory{}, memory{}, memory{}}
	k := keys(8, false)
	for i, v := range []string{"true", "true", "true", "false", "false", "false", "false", "?"} {
		f.orders.set(k[i], v)
	}
	for i, v := range []string{"true", "true", "false", "false", "?"} {
		f.receipts.set(k[i], v)
	}
	hold := keys(1, true)[0]
	f.orders.set(hold, "holdout")
	m := Miner{"bool", func(source string, data []byte) (map[string]string, error) {
		val := string(data)
		if val == "holdout" {
			t.Fatal("validation decoded")
		}
		if val == "?" {
			return nil, nil
		}
		return map[string]string{"flag": val}, nil
	}}
	s := f.snapshot(t, true)
	size := len(f.store)
	plan, err := m.PlanControlChallenge(ctx, s, "orders", "receipts", 1, 1, 1)
	if err != nil || plan == nil || plan.Sensitivity.Unknown != 3 || plan.Sensitivity.HitsToNeutralize != 2 || len(plan.Requests) != 1 || plan.Requests[0].Trigger.Key != k[4] || plan.Requests[0].Outcome.Source != "receipts" {
		t.Fatal(plan, err)
	}
	full, err := m.PlanControlChallenge(ctx, s, "orders", "receipts", 1, 1, 8)
	if err != nil || full == nil || len(full.Requests) != 2 || full.Requests[1].Trigger.Key != k[5] || full.Requests[1].Outcome.Seq != 0 || size != len(f.store) {
		t.Fatal(full, err)
	}
	// A newly observed hit reduces the threshold. The missing trigger
	// never gets scheduled, even when the outcome is also unknown.
	f.receipts.set(k[4], "true")
	next, err := m.PlanControlChallenge(ctx, f.snapshot(t, true), "orders", "receipts", 1, 1, 3)
	if err != nil || next == nil || next.Sensitivity.HitsToNeutralize != 1 || len(next.Requests) != 1 || next.Requests[0].Trigger.Key != k[5] {
		t.Fatal(next, err)
	}
	f.receipts.set(k[5], "true")
	if got, err := m.PlanControlChallenge(ctx, f.snapshot(t, true), "orders", "receipts", 1, 1, 3); err != nil || got != nil {
		t.Fatal(got, err)
	}
	// The original cut is still independently reproducible.
	again, err := m.PlanControlChallenge(ctx, s, "orders", "receipts", 1, 1, 2)
	if err != nil || again == nil || len(again.Requests) != 2 || again.Requests[0] != full.Requests[0] || again.Sensitivity != full.Sensitivity {
		t.Fatal(again, err)
	}
	if got, err := m.PlanControlChallenge(ctx, s, "orders", "receipts", 1, 1, 0); got != nil || !errors.Is(err, ErrInvalid) {
		t.Fatal(got, err)
	}
	// Losing decoder consistency during the second pass must discard the plan.
	unstable := m
	visits := 0
	unstable.Decode = func(source string, data []byte) (map[string]string, error) {
		if source == "receipts" && string(data) == "?" {
			visits++
			if visits > 1 {
				return map[string]string{"flag": "true"}, nil
			}
		}
		return m.Decode(source, data)
	}
	if got, err := unstable.PlanControlChallenge(ctx, s, "orders", "receipts", 1, 1, 2); got != nil || !errors.Is(err, ErrInvalid) {
		t.Fatal(got, err)
	}

}

func TestReviewControlChallenge(t *testing.T) {
	ctx := t.Context()
	f := fixture{memory{}, memory{}, memory{}}
	k := keys(14, false)
	for i, key := range k {
		if i < 7 {
			f.orders.set(key, "true")
		} else {
			f.orders.set(key, "false")
		}
		if i < 6 {
			f.receipts.set(key, "true")
		} else if i < 8 {
			f.receipts.set(key, "false")
		}
	}
	hold := keys(1, true)[0]
	f.orders.set(hold, "holdout")
	m := Miner{"state", func(_ string, data []byte) (map[string]string, error) {
		if string(data) == "holdout" {
			t.Fatal("read validation")
		}
		if string(data) == "?" {
			return nil, nil
		}
		return map[string]string{"v": string(data)}, nil
	}}
	first := f.snapshot(t, true)
	same, err := m.ReviewControlChallenge(ctx, first, first, "orders", "receipts", 1, 1, 6)
	if err != nil || len(same.Results) != 6 || !reflect.DeepEqual(same.Previous, same.Next) || same.Retained == nil || !reflect.DeepEqual(same.RequestedOnly, same.Assessment) {
		t.Fatal(same, err)
	}
	same.Retained.With.Hypothesis.Parameters[0] ^= 1
	if !reflect.DeepEqual(same.Previous, same.Next) {
		t.Fatal("shared association definition")
	}
	for _, row := range same.Results {
		if row.Status != ControlPending || row.Request != row.Current {
			t.Fatal(row)
		}
	}
	f.receipts.set(k[8], "true")
	f.receipts.set(k[9], "false")
	f.receipts.set(k[10], "?")
	f.orders.set(k[11], "true")
	f.orders.set(k[12], "?")
	delete(f.orders, k[13])
	next := f.snapshot(t, false)
	size := len(f.store)
	review, err := m.ReviewControlChallenge(ctx, first, next, "orders", "receipts", 1, 1, 6)
	if err != nil || len(review.Results) != 6 || review.Next != nil || review.Retained == nil || review.Retained.Without.Support != 1 || review.Retained.WithoutMisses != 2 || len(f.store) != size {
		t.Fatal(review, err)
	}
	if a := review.RequestedOnly; a == nil || a.Status != ContrastPositive || a.TriggerHits != 6 || a.TriggerMisses != 1 || a.ControlHits != 1 || a.ControlMisses != 2 || a.Unpaired != 4 {
		t.Fatal(a)
	}
	for i, status := range []ControlStatus{ControlHit, ControlMiss, ControlPending, ControlTriggered, ControlUnknownTrigger, ControlGone} {
		row := review.Results[i]
		if row.Status != status || row.Request.Trigger.Key != k[8+i] || row.Request != review.Previous.Requests[i] {
			t.Fatal(row)
		}
	}
	if review.Results[2].Current.Outcome.Seq == 0 || review.Results[5].Current.Trigger.Seq != 0 {
		t.Fatal(review.Results)
	}
	for _, key := range k[8:] {
		f.orders.set(key, "false")
		f.receipts.set(key, "true")
	}
	tied := f.snapshot(t, true)
	done, err := m.ReviewControlChallenge(ctx, first, tied, "orders", "receipts", 1, 1, 6)
	if err != nil || done.Assessment == nil || done.Assessment.Status != ContrastTied || !reflect.DeepEqual(done.RequestedOnly, done.Assessment) || done.Retained != nil || done.Next != nil || len(done.Results) != 6 {
		t.Fatal(done, err)
	}
	if done.WithoutResolved == nil || !reflect.DeepEqual(done.WithoutResolved, same.Assessment) {
		t.Fatal(done.WithoutResolved)
	}
	fresh, err := m.ReviewControlChallenge(ctx, tied, first, "orders", "receipts", 1, 1, 6)
	if err != nil || fresh.Previous != nil || fresh.Assessment != nil || fresh.RequestedOnly != nil || fresh.WithoutResolved != nil || fresh.Next == nil || fresh.Retained != nil || len(fresh.Results) != 0 {
		t.Fatal(fresh, err)
	}
	// The original rule can lose its contrast even when its trigger
	// support still qualifies. Distinguish that from losing observations.
	check := func(status ContrastStatus) *ContrastAssessment {
		t.Helper()
		got, err := m.ReviewControlChallenge(ctx, first, f.snapshot(t, true), "orders", "receipts", 1, 1, 1)
		if err != nil || got.Assessment == nil || got.Assessment.Status != status || (got.Retained != nil) != (status == ContrastPositive) {
			t.Fatal(status, got, err)
		}
		if got.WithoutResolved == nil || got.WithoutResolved == got.Assessment {
			t.Fatal(got.WithoutResolved)
		}
		if got.Results[0].Status == ControlPending && *got.WithoutResolved != *got.Assessment {
			t.Fatal(got.WithoutResolved, got.Assessment)
		}
		// With budget one only one of the six restored hits was requested.
		if status == ContrastReversed {
			if a := got.WithoutResolved; a.Status != ContrastReversed || a.ControlHits != 6 || a.Unpaired != 1 {
				t.Fatal(a)
			}
			if a := got.RequestedOnly; a == nil || a.Status != ContrastPositive || a.ControlHits != 1 || a.ControlMisses != 1 || a.Unpaired != 5 {
				t.Fatal(a)
			}
		}
		return got.Assessment
	}
	f.receipts.set(k[7], "true")
	reversed := check(ContrastReversed)
	if reversed.TriggerHits != 6 || reversed.TriggerMisses != 1 || reversed.ControlHits != 7 || reversed.ControlMisses != 0 || reversed.Unpaired != 0 {
		t.Fatal(reversed)
	}
	for _, key := range k[7:] {
		f.receipts.set(key, "?")
	}
	if a := check(ContrastInsufficient); a.Unpaired != 7 || a.TriggerHits != 6 {
		t.Fatal(a)
	}
	// A resolved miss may be the sole remaining comparable control.
	f.receipts.set(k[8], "false")
	solo, err := m.ReviewControlChallenge(ctx, first, f.snapshot(t, true), "orders", "receipts", 1, 1, 1)
	if err != nil || solo.Assessment.Status != ContrastPositive || solo.WithoutResolved.Status != ContrastInsufficient || solo.WithoutResolved.Unpaired != 7 {
		t.Fatal(solo, err)
	}
	f.receipts.set(k[8], "?")
	f.orders.set(k[7], "invalid")
	if a := check(ContrastNonBoolean); !a.NonBooleanTrigger || a.NonBooleanOutcome {
		t.Fatal(a)
	}
	f.orders.set(k[7], "false")
	f.receipts.set(k[7], "invalid")
	if a := check(ContrastNonBoolean); a.NonBooleanTrigger || !a.NonBooleanOutcome {
		t.Fatal(a)
	}
	for _, key := range k {
		f.receipts.set(key, "?")
	}
	if a := check(ContrastInsufficient); a.Unpaired != len(k) {
		t.Fatal(a)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if r, err := m.ReviewControlChallenge(canceled, first, tied, "orders", "receipts", 1, 1, 6); !errors.Is(err, context.Canceled) || r.Previous != nil {
		t.Fatal(err, r)
	}
}
