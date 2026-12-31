package semantic

import (
	"context"
	"slices"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

// RefreshSelection reconstructs a deterministic plan on the parent cut.
type RefreshSelection struct {
	Budget                     int
	IncludeBase, DiscoveryOnly bool
}

type RefreshFieldState string

const (
	FieldObserved RefreshFieldState = "observed"
	FieldMissing  RefreshFieldState = "missing"
	FieldSkipped  RefreshFieldState = "skipped"
)

// RefreshOutcome distinguishes observing a field from supporting a rule.
// Remaining is the current missing field, which may differ from Previous.
// RemainingAvailability describes that gap on its own source and is empty
// when Remaining is nil, including when the domain case disappears.
// An absent case has no verdict. Only complete coverage confirms withdrawal.
type RefreshOutcome struct {
	Previous                      belief.RefreshNeed
	Revision                      string
	Verdict                       belief.Verdict
	Withdrawn, UnconfirmedAbsence bool
	FieldState                    RefreshFieldState
	Remaining                     *belief.Gap
	RemainingAvailability         belief.GapAvailability
}

// RefreshReview retains request order and one outcome per prior need.
// PreviousAvailability classifies the request on its original cut.
// CurrentPin indicates inventory availability, not actual use in a verdict.
type RefreshReview struct {
	Request              belief.RefreshRequest
	PreviousAvailability belief.GapAvailability
	Outcomes             []RefreshOutcome
	CurrentPin           *evidence.Ref
	SourceComplete       bool
}

func (r ExperimentReplay) ReviewRefresh(ctx context.Context, selection RefreshSelection) ([]RefreshReview, error) {
	return r.review.ReviewRefresh(ctx, selection)
}

// ReviewRefresh follows the previous plan through one revision without
// treating disappearance from a budgeted queue as successful collection.
func (r ExperimentReview) ReviewRefresh(ctx context.Context, selection RefreshSelection) ([]RefreshReview, error) {
	if selection.Budget < 1 {
		return nil, belief.ErrInvalid
	}
	prior, err := (ExperimentReplay{review: r}).atRound(ctx, 1)
	if err != nil {
		return nil, err
	}
	return r.reviewRefreshFrom(ctx, prior, selection)
}

// StudyRefreshReviewPage reports exactly one page of the original plan.
// Total counts discovery requests on From, not resolved records on To.
// Next belongs to the original view and is zero after the last request.
type StudyRefreshReviewPage struct {
	From, To ReplayRevisions
	Reviews  []RefreshReview
	Total    int
	Next     StudyRefreshCursor
}

func (r ExperimentReplay) ReviewRefreshPage(ctx context.Context, prior *StudyCounterexampleView, cursor StudyRefreshCursor, limit int) (StudyRefreshReviewPage, error) {
	return r.review.ReviewRefreshPage(ctx, prior, cursor, limit)
}

// ReviewRefreshPage rechecks a discovery page against the direct child
// of both pinned judgments. Use the cursor that started the collection
// page. No caller-provided requests or mutable replay reports are trusted.
func (r ExperimentReview) ReviewRefreshPage(ctx context.Context, prior *StudyCounterexampleView, cursor StudyRefreshCursor, limit int) (StudyRefreshReviewPage, error) {
	if err := ctx.Err(); err != nil {
		return StudyRefreshReviewPage{}, err
	}
	if prior == nil || prior.id == "" || limit < 1 {
		return StudyRefreshReviewPage{}, belief.ErrInvalid
	}
	if !r.childOf(prior.header.Revisions) {
		return StudyRefreshReviewPage{}, belief.ErrInvalid
	}
	return r.reviewPinnedPage(ctx, prior, cursor, limit)
}

func (r ExperimentReview) childOf(from ReplayRevisions) bool {
	return r.target.judgment != nil && r.source.judgment != nil &&
		r.target.judgment.ParentID() == from.Target && r.source.judgment.ParentID() == from.Source &&
		(r.base.judgment == nil && from.Base == "" || r.base.judgment != nil && from.Base != "" && r.base.judgment.ParentID() == from.Base)
}

func (r ExperimentReplay) RefreshPageHistory(ctx context.Context, prior *StudyCounterexampleView, cursor StudyRefreshCursor, limit, maxRounds int) ([]StudyRefreshReviewPage, error) {
	return r.review.RefreshPageHistory(ctx, prior, cursor, limit, maxRounds)
}

// RefreshPageHistory follows the same original discovery requests through
// every subsequent judgment on both lineages, oldest first. From and request
// identities stay fixed even when an intervening plan dropped the case.
// A detached lineage, missing cut or exceeded bound returns no partial rows.
func (r ExperimentReview) RefreshPageHistory(ctx context.Context, prior *StudyCounterexampleView, cursor StudyRefreshCursor, limit, maxRounds int) ([]StudyRefreshReviewPage, error) {
	if prior == nil || prior.id == "" || limit < 1 || maxRounds < 1 {
		return nil, belief.ErrInvalid
	}
	from := prior.header.Revisions
	var pages []StudyRefreshReviewPage
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		refs, err := r.Revisions()
		if err != nil || refs == from || r.target.judgment.ParentID() == "" || r.source.judgment.ParentID() == "" {
			return nil, belief.ErrInvalid
		}
		page, err := r.reviewPinnedPage(ctx, prior, cursor, limit)
		if err != nil {
			return nil, err
		}
		pages = append(pages, page)
		if r.childOf(from) {
			slices.Reverse(pages)
			return pages, nil
		}
		if len(pages) == maxRounds {
			return nil, ErrReplayLimit
		}
		r, err = (ExperimentReplay{review: r}).atRound(ctx, 1)
		if err != nil {
			return nil, err
		}
	}
}

func (r ExperimentReview) reviewPinnedPage(ctx context.Context, prior *StudyCounterexampleView, cursor StudyRefreshCursor, limit int) (StudyRefreshReviewPage, error) {
	from := prior.header.Revisions
	to, err := r.Revisions()
	if err != nil {
		return StudyRefreshReviewPage{}, err
	}
	page, err := prior.RefreshPage(ctx, cursor, limit)
	if err != nil {
		return StudyRefreshReviewPage{}, err
	}
	requests := make([]belief.RefreshRequest, len(page.Requests))
	for i, row := range page.Requests {
		requests[i] = row.Request
	}
	reviews, err := r.reviewRequests(ctx, prior.review, requests)
	if err != nil {
		return StudyRefreshReviewPage{}, err
	}
	return StudyRefreshReviewPage{From: from, To: to, Reviews: reviews, Total: page.Total, Next: page.Next}, nil
}

// The caller verifies the direct parent relationship before reusing a cut.
func (r ExperimentReview) reviewRefreshFrom(ctx context.Context, prior ExperimentReview, selection RefreshSelection) ([]RefreshReview, error) {
	refs, err := prior.Revisions()
	if err != nil || !r.childOf(refs) {
		return nil, belief.ErrInvalid
	}
	requests, err := prior.planRefresh(ctx, selection)
	if err != nil {
		return nil, err
	}
	return r.reviewRequests(ctx, prior, requests)
}

func (r ExperimentReview) reviewRequests(ctx context.Context, prior ExperimentReview, requests []belief.RefreshRequest) ([]RefreshReview, error) {
	var err error
	children := map[string]reviewedExperiment{}
	miners := map[string]belief.Miner{}
	// Requests identify the original judgments, not the previous round.
	parents := [...]reviewedExperiment{prior.target, prior.source, prior.base}
	for i, side := range [...]reviewedExperiment{r.target, r.source, r.base} {
		if side.judgment == nil {
			continue
		}
		if parents[i].judgment == nil {
			return nil, belief.ErrInvalid
		}
		id := parents[i].judgment.ID()
		if old := children[id]; old.judgment != nil && old.judgment.ID() != side.judgment.ID() {
			return nil, belief.ErrInvalid
		}
		children[id] = side
	}
	previous := prior.target.judgment.Inventory()
	views := r.target.judgment.Inventory()
	domain, ok := views[r.target.judgment.Hypothesis().Domain]
	if !ok {
		return nil, belief.ErrInvalid
	}
	out := make([]RefreshReview, len(requests))
	for i, req := range requests {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		view, found := views[req.Source]
		if !found {
			return nil, belief.ErrInvalid
		}
		row := RefreshReview{
			Request:              req,
			PreviousAvailability: belief.GapAvailabilityAt(previous[req.Source], req.Key),
			SourceComplete:       view.Complete(),
			Outcomes:             make([]RefreshOutcome, len(req.Needs)),
		}
		if pin, found := view.Lookup(req.Key); found {
			row.CurrentPin = &pin
		}
		for j, need := range req.Needs {
			side := children[need.BeliefID]
			b := side.judgment
			if b == nil {
				return nil, belief.ErrInvalid
			}
			result := RefreshOutcome{Previous: need, Revision: b.ID()}
			verdict, present := b.VerdictAt(req.Key)
			if !present {
				result.Withdrawn = domain.Complete()
				result.UnconfirmedAbsence = !domain.Complete()
			} else {
				result.Verdict = verdict
				if verdict == belief.Unknown {
					m, ok := miners[need.BeliefID]
					if !ok {
						m, err = side.experiment.Schema.Miner()
						if err != nil {
							return nil, err
						}
						miners[need.BeliefID] = m
					}
					result.Remaining, err = m.GapAt(b, req.Key)
					if err != nil {
						return nil, err
					}
					if result.Remaining == nil {
						return nil, belief.ErrInvalid
					}
					result.RemainingAvailability = belief.GapAvailabilityAt(views[result.Remaining.Source], req.Key)
				}
				then := side.experiment.Rule.Then
				switch {
				case result.Remaining != nil && result.Remaining.Source == req.Source && result.Remaining.Field == need.Field:
					result.FieldState = FieldMissing
				case then.Source == req.Source && then.Field == need.Field && (verdict == belief.Outside || verdict == belief.Unknown):
					result.FieldState = FieldSkipped
				default:
					result.FieldState = FieldObserved
				}
			}
			row.Outcomes[j] = result
		}
		out[i] = row
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
