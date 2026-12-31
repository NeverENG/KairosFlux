package semantic

import (
	"cmp"
	"context"
	"math"
	"slices"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

// StudyCounterexampleView pins the selected judgments, including their
// existing contradictions before the first replay of a newly selected pair.
type StudyCounterexampleView struct {
	id     string
	domain evidence.SourceView
	review ExperimentReview
	header StudyCounterexamplePage
	plan   *studyRefreshPlan
}

// A copied view shares the same cache and gate. Only the immutable ranked
// requests are retained, not per-page statuses or caller-owned slices.
type studyRefreshPlan struct {
	gate  chan struct{}
	ready bool
	rows  []belief.RefreshRequest
}

func (v *StudyCounterexampleView) rankedRefresh(ctx context.Context) ([]belief.RefreshRequest, error) {
	p := v.plan
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case p.gate <- struct{}{}:
	}
	defer func() { <-p.gate }()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !p.ready {
		rows, err := v.review.PlanDiscoveryRefresh(ctx, math.MaxInt, false)
		if err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		p.rows, p.ready = rows, true
	}
	return p.rows, nil
}

type StudyCounterexampleCursor struct{ StudyID, After string }

type StudyCounterexample struct {
	Key      string
	Verdicts belief.VerdictPair
}

// Left and Right correspond to TargetHypothesis and SourceHypothesis.
// DomainComplete describes population coverage, not field availability.
type StudyCounterexamplePage struct {
	Revisions                          ReplayRevisions
	TargetHypothesis, SourceHypothesis string
	DomainComplete                     bool
	Cases                              []StudyCounterexample
	Next                               StudyCounterexampleCursor
}

// OpenStudyCounterexamples verifies the same selected lineage as ResumeStudy.
// Reuse the view across pages to avoid reopening snapshots.
func OpenStudyCounterexamples(ctx context.Context, a evidence.Archive, id string) (*StudyCounterexampleView, error) {
	r, _, err := loadSelectedStudy(ctx, a, id)
	if err != nil {
		return nil, err
	}
	return newStudyCounterexampleView(id, r)
}

// OpenInitialCounterexamples reconstructs the baseline before the first
// study round. Use Competition.InitialID from FollowExploration, not a
// replay or study ID. The view and its cursors stay on this exact cut.
func OpenInitialCounterexamples(ctx context.Context, a evidence.Archive, initialID string) (*StudyCounterexampleView, error) {
	r, _, err := loadInitial(ctx, a, initialID)
	if err != nil {
		return nil, err
	}
	return newStudyCounterexampleView(initialID, r)
}

func newStudyCounterexampleView(id string, r ExperimentReview) (*StudyCounterexampleView, error) {
	domain, ok := r.target.judgment.Inventory()[r.target.experiment.Rule.If.Source]
	if !ok {
		return nil, belief.ErrInvalid
	}
	refs, err := r.Revisions()
	if err != nil {
		return nil, err
	}
	header := StudyCounterexamplePage{Revisions: refs, DomainComplete: domain.Complete(),
		TargetHypothesis: r.target.judgment.Hypothesis().ID(),
		SourceHypothesis: r.source.judgment.Hypothesis().ID()}
	return &StudyCounterexampleView{id: id, domain: domain, review: r, header: header,
		plan: &studyRefreshPlan{gate: make(chan struct{}, 1)}}, nil
}

func (v *StudyCounterexampleView) active(key string) (belief.VerdictPair, bool) {
	if belief.ValidationKey(key) {
		return belief.VerdictPair{}, false
	}
	x, _ := v.review.target.judgment.VerdictAt(key)
	y, _ := v.review.source.judgment.VerdictAt(key)
	return belief.VerdictPair{Left: x, Right: y}, x == belief.Contradicts || y == belief.Contradicts
}

// Page lists discovery cases in key order. Start with a zero cursor and
// stop when Next is zero. Joint contradictions appear once. A missing case
// in this snapshot does not establish resolution of an earlier task.
func (v *StudyCounterexampleView) Page(ctx context.Context, cursor StudyCounterexampleCursor, limit int) (StudyCounterexamplePage, error) {
	if v == nil || v.id == "" || limit < 1 {
		return StudyCounterexamplePage{}, belief.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return StudyCounterexamplePage{}, err
	}
	if cursor != (StudyCounterexampleCursor{}) {
		if cursor.StudyID != v.id || cursor.After == "" {
			return StudyCounterexamplePage{}, belief.ErrInvalid
		}
		if _, ok := v.active(cursor.After); !ok {
			return StudyCounterexamplePage{}, belief.ErrInvalid
		}
	}
	page := v.header
	for key := range v.domain.KeysAfter(cursor.After) {
		if err := ctx.Err(); err != nil {
			return StudyCounterexamplePage{}, err
		}
		pair, ok := v.active(key)
		if !ok {
			continue
		}
		if len(page.Cases) == limit {
			page.Next = StudyCounterexampleCursor{v.id, page.Cases[limit-1].Key}
			break
		}
		page.Cases = append(page.Cases, StudyCounterexample{key, pair})
	}
	return page, nil
}

// StudyCaseRef identifies a discovery case across revisions and side changes.
// Hypothesis is the stable ID from TargetHypothesis or SourceHypothesis.
type StudyCaseRef struct {
	Hypothesis, Key string
}

type StudyCaseState string

const (
	StudyCasePresent     StudyCaseState = "present"
	StudyCaseAbsent      StudyCaseState = "absent"
	StudyCaseUnconfirmed StudyCaseState = "unconfirmed"
	StudyCaseUntracked   StudyCaseState = "untracked"
)

// StudyCaseStatus has a verdict only for present cases. Untracked means
// the current pair does not include this hypothesis, not that it was fixed.
type StudyCaseStatus struct {
	StudyCaseRef
	Snapshot, Revision string
	State              StudyCaseState
	Verdict            belief.Verdict
}

// Reconcile looks up pending cases directly, including changes that never
// cross the contradiction boundary (for example Unknown to Supports).
// Preserve order and duplicates. Invalid or holdout keys reject the batch.
func (v *StudyCounterexampleView) Reconcile(ctx context.Context, pending []StudyCaseRef) ([]StudyCaseStatus, error) {
	if v == nil || v.id == "" {
		return nil, belief.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var out []StudyCaseStatus
	for _, ref := range pending {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !studyID(ref.Hypothesis) || !valid(ref.Key) || belief.ValidationKey(ref.Key) {
			return nil, belief.ErrInvalid
		}
		row := StudyCaseStatus{StudyCaseRef: ref, Snapshot: v.header.Revisions.Snapshot}
		var judgment *belief.Belief
		switch ref.Hypothesis {
		case v.header.TargetHypothesis:
			judgment = v.review.target.judgment
		case v.header.SourceHypothesis:
			judgment = v.review.source.judgment
		default:
			row.State = StudyCaseUntracked
			out = append(out, row)
			continue
		}
		row.Revision = judgment.ID()
		if verdict, ok := judgment.VerdictAt(ref.Key); ok {
			row.State, row.Verdict = StudyCasePresent, verdict
		} else if v.domain.Complete() {
			row.State = StudyCaseAbsent
		} else {
			row.State = StudyCaseUnconfirmed
		}
		out = append(out, row)
	}
	return out, nil
}

// StudyCaseExplanation includes only the requested hypothesis. Trace is
// present exactly for StudyCasePresent and can contain source excerpts.
type StudyCaseExplanation struct {
	StudyCaseStatus
	Trace *InterpretationTrace
}

// ExplainPending reconciles the whole batch before reading any excerpts.
// Missing and untracked cases retain their positions without a trace.
func (v *StudyCounterexampleView) ExplainPending(ctx context.Context, pending []StudyCaseRef) ([]StudyCaseExplanation, error) {
	rows, err := v.Reconcile(ctx, pending)
	if err != nil {
		return nil, err
	}
	out := make([]StudyCaseExplanation, len(rows))
	for i, row := range rows {
		out[i].StudyCaseStatus = row
	}
	for _, side := range []reviewedExperiment{v.review.target, v.review.source} {
		var reader traceReader
		ready := false
		h := side.judgment.Hypothesis().ID()
		for i, row := range rows {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if row.State != StudyCasePresent || row.Hypothesis != h {
				continue
			}
			if !ready {
				reader, err = side.experiment.Schema.newTraceReader()
				if err != nil {
					return nil, err
				}
				ready = true
			}
			trace, err := side.explain(reader, row.Key)
			if err != nil {
				return nil, err
			}
			out[i].Trace = &trace
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// StudyVerdictCounts separates discovery from validation for one joint
// verdict. Left is Target and Right is Source, including Unknown and Outside.
type StudyVerdictCounts struct {
	Verdicts              belief.VerdictPair
	Discovery, Validation int
}

// StudyVerification summarizes the selected pair on one archived cut.
// Pairs contains only observed combinations, ordered by left then right
// verdict. It exposes neither sample keys nor excerpts.
type StudyVerification struct {
	Revisions                          ReplayRevisions
	TargetHypothesis, SourceHypothesis string
	Target, Source                     belief.Verification
	Pairs                              []StudyVerdictCounts
}

// Verification is a read-only audit after selection. Validation observations
// never enter the discovery queue or influence the next study decision.
func (v *StudyCounterexampleView) Verification(ctx context.Context) (StudyVerification, error) {
	if v == nil || v.id == "" {
		return StudyVerification{}, belief.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return StudyVerification{}, err
	}
	left, right := v.review.target.judgment, v.review.source.judgment
	out := StudyVerification{
		Revisions:        v.header.Revisions,
		TargetHypothesis: v.header.TargetHypothesis, SourceHypothesis: v.header.SourceHypothesis,
		Target: left.Verification(), Source: right.Verification(),
	}
	counts := make(map[belief.VerdictPair]StudyVerdictCounts)
	for key := range v.domain.KeysAfter("") {
		if err := ctx.Err(); err != nil {
			return StudyVerification{}, err
		}
		x, okX := left.VerdictAt(key)
		y, okY := right.VerdictAt(key)
		if !okX || !okY {
			return StudyVerification{}, belief.ErrInvalid
		}
		pair := belief.VerdictPair{Left: x, Right: y}
		row := counts[pair]
		row.Verdicts = pair
		if belief.ValidationKey(key) {
			row.Validation++
		} else {
			row.Discovery++
		}
		counts[pair] = row
	}
	for _, row := range counts {
		out.Pairs = append(out.Pairs, row)
	}
	slices.SortFunc(out.Pairs, func(a, b StudyVerdictCounts) int {
		return cmp.Or(cmp.Compare(a.Verdicts.Left, b.Verdicts.Left), cmp.Compare(a.Verdicts.Right, b.Verdicts.Right))
	})
	if err := ctx.Err(); err != nil {
		return StudyVerification{}, err
	}
	return out, nil
}

// StudyPrediction describes both referenced fields even when the trigger
// never fired. The full frozen schema remains part of the hypothesis ID.
type StudyPrediction struct {
	Hypothesis         string
	Rule               belief.Implication
	Condition, Outcome Feature
	Policy             belief.Policy
}

// StudyPredictions describes the competing rules without exposing samples
// or unrelated fields from the archived schemas.
type StudyPredictions struct {
	Revisions      ReplayRevisions
	Target, Source StudyPrediction
}

// Predictions reads the pinned comparison, independent of editable reports.
func (r ExperimentReview) Predictions() (StudyPredictions, error) {
	refs, err := r.Revisions()
	if err != nil {
		return StudyPredictions{}, err
	}
	describe := func(side reviewedExperiment) StudyPrediction {
		x := side.experiment
		p := identifyPrediction(x.Schema, x.Rule)
		return StudyPrediction{
			Hypothesis: side.judgment.Hypothesis().ID(),
			Rule:       x.Rule,
			Condition:  p.condition,
			Outcome:    p.result,
			Policy:     x.Policy,
		}
	}
	return StudyPredictions{Revisions: refs, Target: describe(r.target), Source: describe(r.source)}, nil
}

// Predictions identifies the selected rules without enumerating the domain
// or requiring a counterexample. Returned definitions are value copies.
func (v *StudyCounterexampleView) Predictions() (StudyPredictions, error) {
	if v == nil || v.id == "" {
		return StudyPredictions{}, belief.ErrInvalid
	}
	return v.review.Predictions()
}

// StudyCaseMatch keeps the input identity even when the selected study
// uses a new schema. A different Selected.Hypothesis is a review suggestion,
// never a rewrite of the original judgment or its pending case.
type StudyCaseMatch struct {
	Original StudyCaseRef
	Selected StudyCaseStatus
}

// MatchPending extends Reconcile with optional matches from a pinned review
// on the same evidence cut. Exact IDs take precedence. A changed ID needs
// one unique match by referenced definitions, sources, values and policy,
// plus the same recorded verdict on this discovery case. Absent cases and
// ambiguous matches stay untracked. Input order and duplicates are preserved.
func (v *StudyCounterexampleView) MatchPending(ctx context.Context, original ExperimentReview, pending []StudyCaseRef) ([]StudyCaseMatch, error) {
	rows, err := v.Reconcile(ctx, pending)
	if err != nil {
		return nil, err
	}
	refs, err := original.Revisions()
	if err != nil || refs.Snapshot != v.header.Revisions.Snapshot {
		return nil, belief.ErrInvalid
	}
	type match struct {
		from, to *belief.Belief
		id       string
	}
	matches := map[string]match{}
	for _, old := range []reviewedExperiment{original.target, original.source} {
		x := old.experiment
		p := identifyPrediction(x.Schema, x.Rule)
		id := old.judgment.Hypothesis().ID()
		for _, now := range []reviewedExperiment{v.review.target, v.review.source} {
			y := now.experiment
			if x.Policy != y.Policy || p != identifyPrediction(y.Schema, y.Rule) {
				continue
			}
			if _, ambiguous := matches[id]; ambiguous {
				delete(matches, id)
				break
			}
			matches[id] = match{old.judgment, now.judgment, now.judgment.Hypothesis().ID()}
		}
	}
	out := make([]StudyCaseMatch, len(rows))
	for i, row := range rows {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		out[i] = StudyCaseMatch{row.StudyCaseRef, row}
		m, ok := matches[row.Hypothesis]
		if !ok || row.State != StudyCaseUntracked {
			continue
		}
		before, found := m.from.VerdictAt(row.Key)
		after, present := m.to.VerdictAt(row.Key)
		if found && present && before == after {
			out[i].Selected = StudyCaseStatus{
				StudyCaseRef: StudyCaseRef{Hypothesis: m.id, Key: row.Key},
				Snapshot:     row.Snapshot, Revision: m.to.ID(),
				State: StudyCasePresent, Verdict: after,
			}
		}
	}
	return out, nil
}

// StudyRefreshRequest connects a missing source record or field to the
// selected judgments. Cases[i] identifies Request.Needs[i] across revisions.
// Verdicts are the current Target (left) and Source (right) outcomes.
// Availability describes the requested source, independent of domain coverage.
type StudyRefreshRequest struct {
	Availability belief.GapAvailability
	Request      belief.RefreshRequest
	Cases        []StudyCaseRef
	Verdicts     belief.VerdictPair
}

// PlanDiscoveryRefresh plans collection on the selected pair, including
// before its first replay. The budget counts distinct source records.
// Review on the next replay with the same budget and DiscoveryOnly set.
func (v *StudyCounterexampleView) PlanDiscoveryRefresh(ctx context.Context, budget int) ([]StudyRefreshRequest, error) {
	page, err := v.RefreshPage(ctx, StudyRefreshCursor{}, budget)
	return page.Requests, err
}

// RefreshPage ranks once per view and resolves hypothesis identities
// and verdicts only for the requested page. A cancelled build can retry.
// Cursors are shared with OpenRefreshQueue. Returned pages are independent.
func (v *StudyCounterexampleView) RefreshPage(ctx context.Context, cursor StudyRefreshCursor, limit int) (StudyRefreshPage, error) {
	if v == nil || v.id == "" || limit < 1 {
		return StudyRefreshPage{}, belief.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return StudyRefreshPage{}, err
	}
	requests, err := v.rankedRefresh(ctx)
	if err != nil {
		return StudyRefreshPage{}, err
	}
	page, err := refreshWindow(v.id, cursor, limit, len(requests), func(i int) belief.RefreshRequest { return requests[i] })
	if err != nil {
		return StudyRefreshPage{}, err
	}
	start := cursor.Offset
	requests = requests[start : start+len(page.Requests)]
	inventory := v.review.target.judgment.Inventory()
	for i, request := range requests {
		if err := ctx.Err(); err != nil {
			return StudyRefreshPage{}, err
		}
		left, _ := v.review.target.judgment.VerdictAt(request.Key)
		right, _ := v.review.source.judgment.VerdictAt(request.Key)
		row := StudyRefreshRequest{
			Request:      cloneRefreshRequest(request),
			Availability: belief.GapAvailabilityAt(inventory[request.Source], request.Key),
			Verdicts:     belief.VerdictPair{Left: left, Right: right},
		}
		for _, need := range request.Needs {
			var hypothesis string
			switch need.BeliefID {
			case v.header.Revisions.Target:
				hypothesis = v.header.TargetHypothesis
			case v.header.Revisions.Source:
				hypothesis = v.header.SourceHypothesis
			default:
				return StudyRefreshPage{}, belief.ErrInvalid
			}
			row.Cases = append(row.Cases, StudyCaseRef{Hypothesis: hypothesis, Key: request.Key})
		}
		page.Requests[i] = row
	}
	return page, nil
}

// StudyRefreshQueue freezes the full discovery plan for one selected study.
// Opening it groups and ranks all needs once. Pages own their returned data.
type StudyRefreshQueue struct {
	id   string
	rows []StudyRefreshRequest
}

type StudyRefreshCursor struct {
	StudyID     string
	Offset      int
	Source, Key string
}

type StudyRefreshPage struct {
	Requests []StudyRefreshRequest
	Total    int
	Next     StudyRefreshCursor
}

// OpenRefreshQueue allows a collector to continue past unresolved requests
// at the front of the plan. Use PlanDiscoveryRefresh for a single batch.
func (v *StudyCounterexampleView) OpenRefreshQueue(ctx context.Context) (*StudyRefreshQueue, error) {
	rows, err := v.PlanDiscoveryRefresh(ctx, math.MaxInt)
	if err != nil {
		return nil, err
	}
	return &StudyRefreshQueue{id: v.id, rows: rows}, nil
}

// Page starts at a zero cursor. Next is zero after the last record.
// A cursor can resume on the same archived study, never on a later cut.
func (q *StudyRefreshQueue) Page(ctx context.Context, cursor StudyRefreshCursor, limit int) (StudyRefreshPage, error) {
	if q == nil || q.id == "" || limit < 1 {
		return StudyRefreshPage{}, belief.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return StudyRefreshPage{}, err
	}
	page, err := refreshWindow(q.id, cursor, limit, len(q.rows), func(i int) belief.RefreshRequest { return q.rows[i].Request })
	if err != nil {
		return StudyRefreshPage{}, err
	}
	for i := range page.Requests {
		if err := ctx.Err(); err != nil {
			return StudyRefreshPage{}, err
		}
		row := q.rows[cursor.Offset+i]
		row.Cases = slices.Clone(row.Cases)
		row.Request = cloneRefreshRequest(row.Request)
		page.Requests[i] = row
	}
	return page, nil
}

func cloneRefreshRequest(r belief.RefreshRequest) belief.RefreshRequest {
	r.Needs = slices.Clone(r.Needs)
	if r.Pin != nil {
		pin := *r.Pin
		r.Pin = &pin
	}
	return r
}

func refreshWindow(id string, cursor StudyRefreshCursor, limit, total int, at func(int) belief.RefreshRequest) (StudyRefreshPage, error) {
	start := cursor.Offset
	if cursor != (StudyRefreshCursor{}) {
		if cursor.StudyID != id || start <= 0 || start >= total {
			return StudyRefreshPage{}, belief.ErrInvalid
		}
		prev := at(start - 1)
		if prev.Source != cursor.Source || prev.Key != cursor.Key {
			return StudyRefreshPage{}, belief.ErrInvalid
		}
	}
	end := start + min(limit, total-start)
	page := StudyRefreshPage{Total: total, Requests: make([]StudyRefreshRequest, end-start)}
	if end < total {
		last := at(end - 1)
		page.Next = StudyRefreshCursor{StudyID: id, Offset: end, Source: last.Source, Key: last.Key}
	}
	return page, nil
}
