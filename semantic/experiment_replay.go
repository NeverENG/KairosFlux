package semantic

import (
	"context"
	"errors"
	"slices"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

// ExperimentReplay keeps competing interpretations on one evidence cut.
// No named branch moves. The original conflict remains available for review.
type ExperimentReplay struct {
	FromSnapshot, ToSnapshot string
	Target, Source           belief.Impact
	Base                     *belief.Impact
	Divergences              []belief.DivergenceChange
	// Counterexamples is a discovery-only delta for the two competing sides.
	// Key pending reviews by interpretation and case, not by snapshot.
	Counterexamples []belief.CounterexampleUpdate
	review          ExperimentReview
}

type ReplayRevisions struct{ Snapshot, Target, Source, Base string }

func (r ExperimentReplay) Revisions() (ReplayRevisions, error) {
	return r.review.Revisions()
}

// Revisions identifies the pinned comparison, even before its first replay.
func (r ExperimentReview) Revisions() (ReplayRevisions, error) {
	t, s, b := r.target.judgment, r.source.judgment, r.base.judgment
	if t == nil || s == nil {
		return ReplayRevisions{}, belief.ErrInvalid
	}
	refs := ReplayRevisions{Snapshot: t.SnapshotID(), Target: t.ID(), Source: s.ID()}
	if b != nil {
		refs.Base = b.ID()
	}
	return refs, nil
}

func (a ExperimentMergeAudit) Recheck(ctx context.Context, next *evidence.Snapshot) (ExperimentReplay, error) {
	return ExperimentReview{target: a.prior, source: a.candidate}.Recheck(ctx, next)
}
func (r ExperimentReplay) Recheck(ctx context.Context, next *evidence.Snapshot) (ExperimentReplay, error) {
	return r.review.Recheck(ctx, next)
}
func (r ExperimentReview) Recheck(ctx context.Context, next *evidence.Snapshot) (ExperimentReplay, error) {
	if next == nil || r.target.judgment == nil || r.source.judgment == nil || r.target.judgment.SnapshotID() == next.ID() {
		return ExperimentReplay{}, belief.ErrInvalid
	}
	cut := *next
	// Preflight every local premise before archiving any new judgments.
	for _, side := range []reviewedExperiment{r.target, r.source, r.base} {
		if side.head != nil {
			if err := side.experiment.checkPortable(ctx, side.head, side.key, side.judgment); err != nil {
				return ExperimentReplay{}, err
			}
		}
	}
	out := ExperimentReplay{FromSnapshot: r.target.judgment.SnapshotID(), ToSnapshot: cut.ID()}
	advance := func(side reviewedExperiment, dst *reviewedExperiment, impact *belief.Impact) error {
		child, delta, err := side.judgment.Advance(ctx, &cut)
		if err != nil {
			return err
		}
		*dst = reviewedExperiment{experiment: side.experiment, judgment: child}
		*impact = delta
		return nil
	}
	if err := advance(r.target, &out.review.target, &out.Target); err != nil {
		return ExperimentReplay{}, err
	}
	if err := advance(r.source, &out.review.source, &out.Source); err != nil {
		return ExperimentReplay{}, err
	}
	if r.base.judgment != nil {
		out.Base = new(belief.Impact)
		if err := advance(r.base, &out.review.base, out.Base); err != nil {
			return ExperimentReplay{}, err
		}
	}
	changes, err := belief.CompareReplayDelta(ctx, r.target.judgment, r.source.judgment, out.review.target.judgment, out.review.source.judgment)
	if err != nil {
		return ExperimentReplay{}, err
	}
	out.Divergences = changes.Divergences
	out.Counterexamples = changes.Counterexamples
	return out, nil
}

// atRound follows each archived lineage in lockstep. Never compare
// interpretations from different cuts or fall back to a newer judgment.
func (r ExperimentReplay) atRound(ctx context.Context, back int) (ExperimentReview, error) {
	view := r.review
	if back < 0 || view.target.judgment == nil || view.source.judgment == nil {
		return ExperimentReview{}, belief.ErrInvalid
	}
	for ; back > 0; back-- {
		if err := ctx.Err(); err != nil {
			return ExperimentReview{}, err
		}
		// Open the parent cut once. Each judgment still verifies its own snapshot ID.
		var peer *belief.Belief
		for _, side := range []*reviewedExperiment{&view.target, &view.source, &view.base} {
			if side.judgment == nil {
				continue
			}
			b, ok, err := side.judgment.PreviousOn(ctx, peer)
			if err != nil {
				return ExperimentReview{}, err
			}
			if !ok {
				return ExperimentReview{}, belief.ErrInvalid
			}
			peer = b
			side.judgment = b
		}
	}
	return view, nil
}

// ForkReplay tests a different evidence path from a historical round.
// Offset zero is the current cut. A positive offset follows direct parents.
func (r ExperimentReplay) ForkReplay(ctx context.Context, back int, next *evidence.Snapshot) (ExperimentReplay, error) {
	if next == nil {
		return ExperimentReplay{}, belief.ErrInvalid
	}
	return r.review.ForkReplay(ctx, back, next)
}

// ForkReplay can continue a saved checkpoint from an earlier cut.
// Live claims retain their branch-local proof checks on Recheck.
func (r ExperimentReview) ForkReplay(ctx context.Context, back int, next *evidence.Snapshot) (ExperimentReplay, error) {
	if next == nil {
		return ExperimentReplay{}, belief.ErrInvalid
	}
	cut := *next
	view, err := (ExperimentReplay{review: r}).atRound(ctx, back)
	if err != nil {
		return ExperimentReplay{}, err
	}
	return view.Recheck(ctx, &cut)
}
func (r ExperimentReplay) ExplainCasesAt(ctx context.Context, back int, keys []string) ([]ConflictTrace, error) {
	if len(keys) == 0 {
		return nil, belief.ErrInvalid
	}
	view, err := r.atRound(ctx, back)
	if err != nil {
		return nil, err
	}
	return view.ExplainCases(ctx, keys)
}
func (r ExperimentReplay) ExplainCases(ctx context.Context, keys []string) ([]ConflictTrace, error) {
	return r.review.ExplainCases(ctx, keys)
}
func (r ExperimentReplay) Groups(ctx context.Context, samples int) ([]belief.AlternativeGroup, error) {
	return belief.CompareAlternatives(ctx, r.review.base.judgment, r.review.target.judgment, r.review.source.judgment, samples)
}
func (r ExperimentReplay) PlanRefresh(ctx context.Context, budget int, includeBase bool) ([]belief.RefreshRequest, error) {
	return r.review.PlanRefresh(ctx, budget, includeBase)
}
func (r ExperimentReview) PlanRefresh(ctx context.Context, budget int, includeBase bool) ([]belief.RefreshRequest, error) {
	return r.planRefresh(ctx, RefreshSelection{Budget: budget, IncludeBase: includeBase})
}

func (r ExperimentReplay) PlanDiscoveryRefresh(ctx context.Context, budget int, includeBase bool) ([]belief.RefreshRequest, error) {
	return r.review.PlanDiscoveryRefresh(ctx, budget, includeBase)
}
func (r ExperimentReview) PlanDiscoveryRefresh(ctx context.Context, budget int, includeBase bool) ([]belief.RefreshRequest, error) {
	return r.planRefresh(ctx, RefreshSelection{Budget: budget, IncludeBase: includeBase, DiscoveryOnly: true})
}

func (r ExperimentReview) planRefresh(ctx context.Context, selection RefreshSelection) ([]belief.RefreshRequest, error) {
	budget, includeBase := selection.Budget, selection.IncludeBase
	if budget < 1 || r.target.judgment == nil || r.source.judgment == nil {
		return nil, belief.ErrInvalid
	}
	sides := []reviewedExperiment{r.target, r.source}
	if includeBase && r.base.judgment != nil {
		sides = append(sides, r.base)
	}
	var inputs []belief.RefreshInput
	for _, side := range sides {
		m, err := side.experiment.Schema.Miner()
		if err != nil {
			return nil, err
		}
		inputs = append(inputs, belief.RefreshInput{Miner: m, Belief: side.judgment})
	}
	if selection.DiscoveryOnly {
		return belief.PlanDiscoveryRefreshAcross(ctx, inputs, budget)
	}
	return belief.PlanRefreshAcross(ctx, inputs, budget)
}

// CounterexampleUpdates reconstructs the latest discovery delta after opening
// a replay checkpoint. No exported impact reports or current heads are trusted.
func (r ExperimentReview) CounterexampleUpdates(ctx context.Context) ([]belief.CounterexampleUpdate, error) {
	prior, err := (ExperimentReplay{review: r}).atRound(ctx, 1)
	if err != nil {
		return nil, err
	}
	return belief.DiscoveryCounterexamples(ctx, prior.target.judgment, prior.source.judgment, r.target.judgment, r.source.judgment)
}

// ErrReplayLimit means the requested cursor was not found within the
// supplied history budget. It does not establish that the cursor is valid.
var ErrReplayLimit = errors.New("semantic: replay history limit reached")

// CounterexampleRound includes empty rounds so consumers can advance their
// cursor even when the only changes were in validation data.
type CounterexampleRound struct {
	From, To ReplayRevisions
	Updates  []belief.CounterexampleUpdate
}

func (r ExperimentReplay) CounterexampleHistory(ctx context.Context, after ReplayRevisions, maxRounds int) ([]CounterexampleRound, error) {
	return r.review.CounterexampleHistory(ctx, after, maxRounds)
}

// CounterexampleHistory reconstructs discovery transitions after an exact
// ancestor, oldest first. It never returns a partial suffix on error. A cut
// alone cannot identify the cursor: a later round may revisit the same cut.
func (r ExperimentReview) CounterexampleHistory(ctx context.Context, after ReplayRevisions, maxRounds int) ([]CounterexampleRound, error) {
	if maxRounds < 1 || after.Snapshot == "" || after.Target == "" || after.Source == "" {
		return nil, belief.ErrInvalid
	}
	to, err := r.Revisions()
	if err != nil {
		return nil, err
	}
	var rounds []CounterexampleRound
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if to == after {
			slices.Reverse(rounds)
			return rounds, nil
		}
		if r.target.judgment.ParentID() == "" || r.source.judgment.ParentID() == "" {
			return nil, belief.ErrInvalid
		}
		if len(rounds) == maxRounds {
			return nil, ErrReplayLimit
		}
		prior, err := (ExperimentReplay{review: r}).atRound(ctx, 1)
		if err != nil {
			return nil, err
		}
		from, err := prior.Revisions()
		if err != nil {
			return nil, err
		}
		updates, err := belief.DiscoveryCounterexamples(ctx, prior.target.judgment, prior.source.judgment, r.target.judgment, r.source.judgment)
		if err != nil {
			return nil, err
		}
		rounds = append(rounds, CounterexampleRound{From: from, To: to, Updates: updates})
		r, to = prior, from
	}
}
