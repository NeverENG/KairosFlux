package belief

import (
	"cmp"
	"context"
	"errors"
	"math"
	"slices"
	"sort"

	"github.com/ChronoBrew/KairosFlux/evidence"
)

// Association compares two discovery cohorts for a Boolean observation.
// Each proposal is a strict implication for Verify, not a verdict about
// the association. WithMisses counts observed counterexamples.
type Association struct {
	With, Without             Proposal
	WithMisses, WithoutMisses int
	Unobserved                int
}

// Difference is the observed fraction with the outcome in the true cohort
// minus that fraction in the false cohort. No significance or causality is implied.
func (a Association) Difference() float64 {
	return contrastDifference(a.With.Support, a.WithMisses, a.Without.Support, a.WithoutMisses)
}
func contrastDifference(hit, miss, otherHit, otherMiss int) float64 {
	return float64(hit)/float64(hit+miss) - float64(otherHit)/float64(otherHit+otherMiss)
}

// ControlSensitivity holds the trigger observations fixed and varies only
// the missing outcomes on known controls. Bounds are scenarios, not estimates.
type ControlSensitivity struct {
	Unknown                      int
	MinDifference, MaxDifference float64
	// HitsToNeutralize is the fewest additional control hits needed for
	// Difference to become nonpositive while other missing values stay
	// unknown. Zero means even all unknown controls hitting cannot do it.
	HitsToNeutralize int
}

// ControlSensitivity evaluates a positive association. The supplied count
// must exclude missing triggers and missing outcomes in the trigger cohort.
func (a Association) ControlSensitivity(unknown int) (ControlSensitivity, error) {
	if unknown < 0 || unknown > a.Unobserved || a.With.Support <= 0 || a.WithMisses < 0 ||
		a.Without.Support < 0 || a.WithoutMisses <= 0 ||
		a.With.Support > math.MaxInt-a.WithMisses ||
		a.Without.Support > math.MaxInt-a.WithoutMisses-unknown || a.Difference() <= 0 {
		return ControlSensitivity{}, ErrInvalid
	}
	low, high := a, a
	low.Without.Support += unknown
	high.WithoutMisses += unknown
	result := ControlSensitivity{Unknown: unknown, MinDifference: low.Difference(), MaxDifference: high.Difference()}
	if result.MinDifference <= 0 {
		// Compare using the same rounding as the miner and avoid products
		// of potentially large row counts.
		result.HitsToNeutralize = 1 + sort.Search(unknown, func(i int) bool {
			trial := a
			trial.Without.Support += i + 1
			return trial.Difference() <= 0
		})
	}
	return result, nil
}

var ErrPairLimit = errors.New("belief: distinct feature pair budget exceeded")

// Associations discovers positive contrasts with exceptions, separately
// from Discover's exact implications. Only explicit true/false pairs count.
// Minima apply to joint hits and to observed comparison cases. Freeze a
// shortlist before verifying both cohorts on the same pinned snapshot.
func (m Miner) Associations(ctx context.Context, s *evidence.Snapshot, domain, target string, minHits, maxPairs int) ([]Association, error) {
	return m.contrasts(ctx, s, domain, target, minHits, maxPairs, true, nil, nil)
}

// Contrasts includes predictions with no discovery exceptions, so an
// independent challenge can falsify a seemingly exact relationship.
func (m Miner) Contrasts(ctx context.Context, s *evidence.Snapshot, domain, target string, minHits, maxPairs int) ([]Association, error) {
	return m.contrasts(ctx, s, domain, target, minHits, maxPairs, false, nil, nil)
}

// ObserveContrasts additionally visits target attributes during the same
// discovery scan. The map is borrowed only for the callback. Discard all
// accumulated statistics if the scan fails or exceeds its pair budget.
func (m Miner) ObserveContrasts(ctx context.Context, s *evidence.Snapshot, domain, target string, minHits, maxPairs int, visit func(key string, fields map[string]string)) ([]Association, error) {
	if visit == nil {
		return m.Contrasts(ctx, s, domain, target, minHits, maxPairs)
	}
	return m.ObserveAlignedContrasts(ctx, s, domain, target, minHits, maxPairs, func(key string, _, right map[string]string) { visit(key, right) })
}

// ObserveAlignedContrasts visits both attribute maps for each discovery case
// after applying the pair budget. Maps are borrowed for this callback only.
// Either may be nil. Discard accumulated statistics if the scan fails.
func (m Miner) ObserveAlignedContrasts(ctx context.Context, s *evidence.Snapshot, domain, target string, minHits, maxPairs int, visit func(key string, left, right map[string]string)) ([]Association, error) {
	return m.contrasts(ctx, s, domain, target, minHits, maxPairs, false, nil, visit)
}

func (m Miner) contrasts(ctx context.Context, s *evidence.Snapshot, domain, target string, minHits, maxPairs int, requireMiss bool, watch *ContrastAssessment, visit func(string, map[string]string, map[string]string)) ([]Association, error) {
	if s == nil || m.Decode == nil || !valid(m.Revision) || domain == target || minHits < 1 || maxPairs < 1 {
		return nil, ErrInvalid
	}
	if _, ok := s.Sources()[target]; !ok {
		return nil, ErrInvalid
	}
	type pair struct{ left, right string }
	type counts struct{ hit, miss, otherHit, otherMiss int }
	pairs := map[pair]*counts{}
	nonBooleanLeft, nonBooleanRight := map[string]bool{}, map[string]bool{}
	markNonBoolean := func(attrs map[string]string, seen map[string]bool) {
		for field, value := range attrs {
			if value != "true" && value != "false" {
				seen[field] = true
			}
		}
	}
	rows := 0
	err := Explore(ctx, s, domain, func(c *Case) error {
		left, err := m.attributes(c, domain)
		if err != nil {
			return err
		}
		right, err := m.attributes(c, target)
		if err != nil {
			return err
		}
		// A mixed-type field cannot yield a Boolean comparison consistent
		// with the strict verifier, which treats other values as mismatches.
		markNonBoolean(left, nonBooleanLeft)
		markNonBoolean(right, nonBooleanRight)
		rows++
		for x, a := range left {
			if err := ctx.Err(); err != nil {
				return err
			}
			if a != "true" && a != "false" {
				continue
			}
			for y, b := range right {
				if b != "true" && b != "false" {
					continue
				}
				key := pair{x, y}
				n := pairs[key]
				if n == nil {
					if len(pairs) >= maxPairs {
						return ErrPairLimit
					}
					n = &counts{}
					pairs[key] = n
				}
				switch {
				case a == "true" && b == "true":
					n.hit++
				case a == "true":
					n.miss++
				case b == "true":
					n.otherHit++
				default:
					n.otherMiss++
				}
			}
		}
		if visit != nil {
			visit(c.Key(), left, right)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	// Preserve the original pair before eligibility filters discard it.
	// A pair with no aligned Booleans has no entry in the bounded map.
	if watch != nil {
		key := pair{watch.Rule.If.Field, watch.Rule.Then.Field}
		if n := pairs[key]; n != nil {
			watch.TriggerHits, watch.TriggerMisses = n.hit, n.miss
			watch.ControlHits, watch.ControlMisses = n.otherHit, n.otherMiss
		}
		watch.Unpaired = rows - watch.TriggerHits - watch.TriggerMisses - watch.ControlHits - watch.ControlMisses
		watch.NonBooleanTrigger = nonBooleanLeft[key.left]
		watch.NonBooleanOutcome = nonBooleanRight[key.right]
		watch.Classify(minHits)
	}
	var out []Association
	for key, n := range pairs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if nonBooleanLeft[key.left] || nonBooleanRight[key.right] {
			continue
		}
		if n.hit < minHits || (requireMiss && n.miss == 0) || n.otherHit+n.otherMiss < minHits {
			continue
		}
		proposal := func(value string, hits int) (Proposal, error) {
			r := Implication{Attribute{domain, key.left, value}, Attribute{target, key.right, "true"}}
			return m.proposal(s, r, hits)
		}
		with, err := proposal("true", n.hit)
		if err != nil {
			return nil, err
		}
		without, err := proposal("false", n.otherHit)
		if err != nil {
			return nil, err
		}
		a := Association{with, without, n.miss, n.otherMiss, rows - n.hit - n.miss - n.otherHit - n.otherMiss}
		if a.Difference() > 0 {
			out = append(out, a)
		}
	}
	slices.SortFunc(out, func(a, b Association) int {
		return cmp.Or(cmp.Compare(b.Difference(), a.Difference()), cmp.Compare(b.With.Support, a.With.Support), slices.Compare(a.With.Hypothesis.Parameters, b.With.Hypothesis.Parameters))
	})
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// ControlCheck identifies a known false trigger and an unresolved outcome.
// A zero Outcome means the row was absent on this cut. It does not authorize
// inserting a record. The field to check is Association.With.Rule.Then.
type ControlCheck struct {
	Trigger, Outcome evidence.Ref
}

// ControlChallenge is a read-only collection plan for one discovery
// association. The requests are questions, not assumed positive outcomes.
type ControlChallenge struct {
	Association Association
	Sensitivity ControlSensitivity
	Requests    []ControlCheck
}

// PlanControlChallenge selects the positive association that could lose its
// contrast with the fewest newly observed control hits. Ties keep Contrasts
// order. A nil plan means no eligible contrast is vulnerable on this cut.
// Replan on a new snapshot after collecting the requested evidence.
func (m Miner) PlanControlChallenge(ctx context.Context, s *evidence.Snapshot, domain, target string, minHits, maxPairs, budget int) (*ControlChallenge, error) {
	return m.planControlChallenge(ctx, s, domain, target, minHits, maxPairs, budget, nil)
}

func (m Miner) planControlChallenge(ctx context.Context, s *evidence.Snapshot, domain, target string, minHits, maxPairs, budget int, review *ControlChallengeReview) (*ControlChallenge, error) {
	if budget < 1 {
		return nil, ErrInvalid
	}
	s = pinSnapshot(s)
	controls := map[string]int{}
	var watch *ContrastAssessment
	var observe func(string, map[string]string, map[string]string)
	if review != nil && review.Previous != nil {
		observe = review.observeControls(s)
		watch = &ContrastAssessment{Rule: review.Previous.Association.With.Rule}
		review.Assessment = watch
	}
	rows, err := m.contrasts(ctx, s, domain, target, minHits, maxPairs, false, watch, func(key string, left, right map[string]string) {
		if observe != nil {
			observe(key, left, right)
		}
		for field, value := range left {
			if value == "false" {
				controls[field]++
			}
		}
	})
	if err != nil {
		return nil, err
	}
	if watch != nil && watch.Status == ContrastPositive {
		for i := range rows {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if rows[i].With.Rule == review.Previous.Association.With.Rule {
				current := rows[i]
				// Retained and Next can describe the same association. Keep
				// caller edits to their serialized definitions independent.
				current.With.Hypothesis.Parameters = slices.Clone(current.With.Hypothesis.Parameters)
				current.Without.Hypothesis.Parameters = slices.Clone(current.Without.Hypothesis.Parameters)
				review.Retained = &current
				break
			}
		}
	}
	var plan *ControlChallenge
	for _, a := range rows {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		unknown := controls[a.With.Rule.If.Field] - a.Without.Support - a.WithoutMisses
		risk, err := a.ControlSensitivity(unknown)
		if err != nil {
			return nil, err
		}
		if risk.HitsToNeutralize == 0 || plan != nil && risk.HitsToNeutralize >= plan.Sensitivity.HitsToNeutralize {
			continue
		}
		plan = &ControlChallenge{Association: a, Sensitivity: risk}
		if risk.HitsToNeutralize == 1 {
			break
		}
	}
	if plan == nil {
		return nil, ctx.Err()
	}
	// Resolve keys only for the winner. This avoids keeping missing key lists
	// for every pair while still checking the cohort size on the second pass.
	rule := plan.Association.With.Rule
	sources := s.Sources()
	limit := min(budget, plan.Sensitivity.HitsToNeutralize)
	missing := 0
	err = Explore(ctx, s, domain, func(c *Case) error {
		left, err := m.attributes(c, domain)
		if err != nil || left[rule.If.Field] != "false" {
			return err
		}
		right, err := m.attributes(c, target)
		if err != nil {
			return err
		}
		if _, known := right[rule.Then.Field]; known {
			return nil
		}
		missing++
		if len(plan.Requests) < limit {
			trigger, _ := sources[domain].Lookup(c.Key())
			outcome, _ := sources[target].Lookup(c.Key())
			plan.Requests = append(plan.Requests, ControlCheck{Trigger: trigger, Outcome: outcome})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if missing != plan.Sensitivity.Unknown {
		return nil, ErrInvalid
	}
	return plan, nil
}

// ControlStatus describes a previously requested record on the next cut.
// Only ControlHit and ControlMiss are observed outcomes on a known control.
type ControlStatus string

const (
	ControlHit            ControlStatus = "hit"
	ControlMiss           ControlStatus = "miss"
	ControlPending        ControlStatus = "pending"
	ControlTriggered      ControlStatus = "triggered"
	ControlUnknownTrigger ControlStatus = "unknown-trigger"
	ControlGone           ControlStatus = "absent-from-domain"
)

type ControlResult struct {
	Request ControlCheck
	Current ControlCheck
	Status  ControlStatus
}

// ContrastStatus explains the discovery eligibility of the original rule.
// Type and support checks take precedence over numerical direction.
type ContrastStatus string

const (
	ContrastNonBoolean   ContrastStatus = "non-boolean"
	ContrastInsufficient ContrastStatus = "insufficient"
	ContrastPositive     ContrastStatus = "positive"
	ContrastTied         ContrastStatus = "tied"
	ContrastReversed     ContrastStatus = "reversed"
)

// ContrastAssessment counts the original pair in a discovery cohort.
// Unpaired includes rows missing either Boolean and non-Boolean values.
type ContrastAssessment struct {
	Rule                                 Implication
	Status                               ContrastStatus
	TriggerHits, TriggerMisses           int
	ControlHits, ControlMisses           int
	Unpaired                             int
	NonBooleanTrigger, NonBooleanOutcome bool
}

// Classify updates Status after cohort counts change. Invalid counts or
// thresholds are treated as insufficient evidence.
func (a *ContrastAssessment) Classify(minHits int) {
	switch {
	case a.NonBooleanTrigger || a.NonBooleanOutcome:
		a.Status = ContrastNonBoolean
	case minHits < 1 || a.Unpaired < 0 || a.TriggerHits < minHits || a.TriggerMisses < 0 ||
		a.ControlHits < 0 || a.ControlMisses < 0 || a.TriggerHits > math.MaxInt-a.TriggerMisses ||
		a.ControlHits > math.MaxInt-a.ControlMisses || a.ControlHits+a.ControlMisses < minHits:
		a.Status = ContrastInsufficient
	default:
		d := contrastDifference(a.TriggerHits, a.TriggerMisses, a.ControlHits, a.ControlMisses)
		switch {
		case d > 0:
			a.Status = ContrastPositive
		case d < 0:
			a.Status = ContrastReversed
		default:
			a.Status = ContrastTied
		}
	}
}

type ControlChallengeReview struct {
	FromSnapshot, Snapshot string
	Previous, Next         *ControlChallenge
	Results                []ControlResult
	// Assessment is nil only when the earlier cut had no challenge.
	Assessment *ContrastAssessment
	// RequestedOnly freezes the previous discovery cohort and fills only
	// requested outcomes that resolved on still-false triggers. This is a
	// scenario, not a snapshot or causal attribution. Nil without a plan.
	RequestedOnly *ContrastAssessment
	// WithoutResolved masks the same resolved control outcomes on the new
	// discovery cut, retaining all other changes, including type drift.
	// Nil without a previous plan.
	WithoutResolved *ContrastAssessment
	// Retained is the original rule if it still qualifies as a positive
	// contrast, regardless of which association is now scheduled.
	Retained *Association
}

// ReviewControlChallenge reconstructs the previous plan with the supplied
// settings, checks its requests and plans again on the new evidence.
// No collection or write is implied. Missing membership on an incomplete
// cut does not establish deletion. Results follow the previous request order.
func (m Miner) ReviewControlChallenge(ctx context.Context, before, after *evidence.Snapshot, domain, target string, minHits, maxPairs, budget int) (ControlChallengeReview, error) {
	if err := ctx.Err(); err != nil {
		return ControlChallengeReview{}, err
	}
	before, after = pinSnapshot(before), pinSnapshot(after)
	if _, err := before.Diff(after); err != nil {
		return ControlChallengeReview{}, err
	}
	previous, err := m.PlanControlChallenge(ctx, before, domain, target, minHits, maxPairs, budget)
	if err != nil {
		return ControlChallengeReview{}, err
	}
	review := ControlChallengeReview{FromSnapshot: before.ID(), Snapshot: after.ID(), Previous: previous}
	review.Next, err = m.planControlChallenge(ctx, after, domain, target, minHits, maxPairs, budget, &review)
	if err != nil {
		return ControlChallengeReview{}, err
	}
	if previous != nil {
		a := previous.Association
		projection := &ContrastAssessment{
			Rule:        a.With.Rule,
			TriggerHits: a.With.Support, TriggerMisses: a.WithMisses,
			ControlHits: a.Without.Support, ControlMisses: a.WithoutMisses,
			Unpaired: a.Unobserved,
		}
		masked := *review.Assessment
		for _, row := range review.Results {
			switch row.Status {
			case ControlHit:
				projection.ControlHits++
				masked.ControlHits--
			case ControlMiss:
				projection.ControlMisses++
				masked.ControlMisses--
			default:
				continue
			}
			projection.Unpaired--
			masked.Unpaired++
		}
		projection.Classify(minHits)
		review.RequestedOnly = projection
		masked.Classify(minHits)
		review.WithoutResolved = &masked
	}
	if err := ctx.Err(); err != nil {
		return ControlChallengeReview{}, err
	}
	return review, nil
}

func (r *ControlChallengeReview) observeControls(s *evidence.Snapshot) func(string, map[string]string, map[string]string) {
	rule := r.Previous.Association.With.Rule
	sources := s.Sources()
	indices := map[string]int{}
	for i, request := range r.Previous.Requests {
		indices[request.Trigger.Key] = i
		r.Results = append(r.Results, ControlResult{Request: request, Status: ControlGone})
	}
	return func(key string, left, right map[string]string) {
		i, ok := indices[key]
		if !ok {
			return
		}
		row := &r.Results[i]
		row.Current.Trigger, _ = sources[rule.If.Source].Lookup(key)
		row.Current.Outcome, _ = sources[rule.Then.Source].Lookup(key)
		switch left[rule.If.Field] {
		case "true":
			row.Status = ControlTriggered
		case "false":
			switch right[rule.Then.Field] {
			case "true":
				row.Status = ControlHit
			case "false":
				row.Status = ControlMiss
			default:
				row.Status = ControlPending
			}
		default:
			row.Status = ControlUnknownTrigger
		}
	}
}
