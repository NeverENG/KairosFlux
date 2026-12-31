package belief

import (
	"cmp"
	"context"
	"slices"
)

// VerdictPair describes one case on two interpretations. Both values are
// empty when the case is absent from the population on this cut.
type VerdictPair struct{ Left, Right Verdict }

// Opposed requires concrete evidence on both sides. Outside and Unknown
// can explain a disagreement but never count as opposing evidence.
func (p VerdictPair) Opposed() bool {
	return p.Left == Supports && p.Right == Contradicts || p.Right == Supports && p.Left == Contradicts
}

type DivergenceChange struct {
	Key           string
	Before, After VerdictPair
}

// CompareReplays reports only changed disagreements, including reversals,
// convergence and withdrawals. Each child must be a direct revision of
// its corresponding parent. The two sides must share both evidence cuts.
// The report is ordered by case key and independent of mutable Impact data.
func CompareReplays(ctx context.Context, left, right, nextLeft, nextRight *Belief) ([]DivergenceChange, error) {
	var changes []DivergenceChange
	err := compareKeys(ctx, left, right, nextLeft, nextRight, &changes, nil, nil)
	if err != nil {
		return nil, err
	}
	return changes, nil
}

// CounterexampleUpdate records one discovery case, including when both
// interpretations fail together. Empty verdicts denote absence, not support.
type CounterexampleUpdate struct {
	Key                string
	Before, After      VerdictPair
	UnconfirmedAbsence bool
}

// DiscoveryCounterexamples reports entries into and exits from contradiction.
// Only a transition to Supports supplies positive evidence. Unknown needs
// follow-up, and an incomplete population cannot confirm a withdrawal.
func DiscoveryCounterexamples(ctx context.Context, left, right, nextLeft, nextRight *Belief) ([]CounterexampleUpdate, error) {
	var changes []CounterexampleUpdate
	err := compareKeys(ctx, left, right, nextLeft, nextRight, nil, &changes, nil)
	if err != nil {
		return nil, err
	}
	return changes, nil
}

// UnknownUpdate records an entry into or exit from Unknown on either
// side when neither side crossed the contradiction boundary.
type UnknownUpdate CounterexampleUpdate

// DiscoveryDelta partitions case keys so that a joint change produces
// one notification. Both slices are sorted and exclude validation cases.
type DiscoveryDelta struct {
	Counterexamples []CounterexampleUpdate
	UnknownChanges  []UnknownUpdate
}

// CompareDiscovery includes changes outside any budgeted refresh plan.
func CompareDiscovery(ctx context.Context, left, right, nextLeft, nextRight *Belief) (DiscoveryDelta, error) {
	var delta DiscoveryDelta
	if err := compareKeys(ctx, left, right, nextLeft, nextRight, nil, &delta.Counterexamples, &delta.UnknownChanges); err != nil {
		return DiscoveryDelta{}, err
	}
	return delta, nil
}

// ReplayDelta keeps all disagreement changes separate from discovery-only
// counterexample updates. A case can occur in both reports or only one.
type ReplayDelta struct {
	Divergences     []DivergenceChange
	Counterexamples []CounterexampleUpdate
}

// CompareReplayDelta builds both reports in one pass over the changed keys.
// A reopened full checkpoint requires a single scan of the population.
func CompareReplayDelta(ctx context.Context, left, right, nextLeft, nextRight *Belief) (ReplayDelta, error) {
	var delta ReplayDelta
	if err := compareKeys(ctx, left, right, nextLeft, nextRight, &delta.Divergences, &delta.Counterexamples, nil); err != nil {
		return ReplayDelta{}, err
	}
	return delta, nil
}

// A nil destination skips that report, including its allocation and sorting.
func compareKeys(ctx context.Context, left, right, nextLeft, nextRight *Belief, divergences *[]DivergenceChange, updates *[]CounterexampleUpdate, unknown *[]UnknownUpdate) error {
	if left == nil || right == nil || nextLeft == nil || nextRight == nil ||
		left.ID() == "" || right.ID() == "" || nextLeft.ID() == "" || nextRight.ID() == "" ||
		left.SnapshotID() != right.SnapshotID() || nextLeft.SnapshotID() != nextRight.SnapshotID() ||
		left.rec.Hypothesis.Domain != right.rec.Hypothesis.Domain ||
		left.snapshot.Scope() != nextLeft.snapshot.Scope() ||
		nextLeft.ParentID() != left.ID() || nextRight.ParentID() != right.ID() ||
		nextLeft.rec.Hypothesis.ID() != left.rec.Hypothesis.ID() || nextRight.rec.Hypothesis.ID() != right.rec.Hypothesis.ID() ||
		nextLeft.Policy() != left.Policy() || nextRight.Policy() != right.Policy() {
		return ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Only a missing case needs the coverage assertion. Resolve it lazily.
	var complete *bool
	check := func(key string) {
		before := VerdictPair{left.rec.Trials[key].Verdict, right.rec.Trials[key].Verdict}
		after := VerdictPair{nextLeft.rec.Trials[key].Verdict, nextRight.rec.Trials[key].Verdict}
		if before == after {
			return
		}
		if divergences != nil && (before.Left != before.Right || after.Left != after.Right) {
			*divergences = append(*divergences, DivergenceChange{key, before, after})
		}
		if updates == nil {
			return
		}
		crosses := func(v Verdict) bool {
			return (before.Left == v) != (after.Left == v) || (before.Right == v) != (after.Right == v)
		}
		flipped := crosses(Contradicts)
		if !flipped && (unknown == nil || !crosses(Unknown)) {
			return
		}
		if ValidationKey(key) {
			return
		}
		update := CounterexampleUpdate{Key: key, Before: before, After: after}
		if after == (VerdictPair{}) {
			if complete == nil {
				known := nextLeft.Inventory()[nextLeft.rec.Hypothesis.Domain].Complete()
				complete = &known
			}
			update.UnconfirmedAbsence = !*complete
		}
		if flipped {
			*updates = append(*updates, update)
		} else {
			*unknown = append(*unknown, UnknownUpdate(update))
		}
	}
	// A pair can only change when at least one side changed verdict.
	// Merge the sorted private indexes without allocating a union map.
	a, b := nextLeft.changed, nextRight.changed
	if a != nil && b != nil {
		for len(a)+len(b) > 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			switch {
			case len(b) == 0 || len(a) > 0 && a[0] < b[0]:
				check(a[0])
				a = a[1:]
			case len(a) == 0 || b[0] < a[0]:
				check(b[0])
				b = b[1:]
			default:
				check(a[0])
				a, b = a[1:], b[1:]
			}
		}
		return ctx.Err()
	}
	// A reopened full checkpoint contains no direct-parent delta.
	for key := range left.rec.Trials {
		if err := ctx.Err(); err != nil {
			return err
		}
		check(key)
	}
	for key := range nextLeft.rec.Trials {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, ok := left.rec.Trials[key]; !ok {
			check(key)
		}
	}
	if divergences != nil {
		slices.SortFunc(*divergences, func(a, b DivergenceChange) int { return cmp.Compare(a.Key, b.Key) })
	}
	if updates != nil {
		slices.SortFunc(*updates, func(a, b CounterexampleUpdate) int { return cmp.Compare(a.Key, b.Key) })
	}
	if unknown != nil {
		slices.SortFunc(*unknown, func(a, b UnknownUpdate) int { return cmp.Compare(a.Key, b.Key) })
	}
	return ctx.Err()
}
