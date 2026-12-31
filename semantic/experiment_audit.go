package semantic

import (
	"context"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/branch"
)

// ExperimentMergeAudit records what would change for a single question.
// ScopeChanged concerns the antecedent; OutcomeChanged concerns the
// consequent. Neither is inferred from a change in aggregate counts.
type ExperimentMergeAudit struct {
	// Immutable branch commits, distinct from the judgment revisions.
	TargetCommit, SourceCommit, Key             string
	ScopeChanged, OutcomeChanged, PolicyChanged bool
	Before, After                               belief.Verification
	// Hold one variable fixed when both the rule and thresholds changed.
	BeforeUnderCandidatePolicy, AfterUnderPriorPolicy belief.Verification
	PriorPolicy, CandidatePolicy                      belief.Policy
	Counterexamples                                   belief.CounterexampleAudit
	prior, candidate                                  reviewedExperiment
}

// PreviewExperimentMerge audits a proposed replacement, including a clean
// merge that narrows the scope. Pass nil choices for an unresolved preview.
// The returned plan covers the entire merge. The audit covers only key.
// No head moves. Unresolved conflicts require a new PreviewWith choice.
func PreviewExperimentMerge(ctx context.Context, a branch.Store, target, source *branch.Branch, actor, key string, choices map[string]branch.Choice) (*branch.Plan, ExperimentMergeAudit, error) {
	if a == nil || target == nil || source == nil || target.Snapshot() == nil || source.Snapshot() == nil {
		return nil, ExperimentMergeAudit{}, belief.ErrInvalid
	}
	plan, err := target.PreviewWith(ctx, source, actor, choices)
	if err != nil {
		return nil, ExperimentMergeAudit{}, err
	}
	if len(plan.Conflicts) != 0 {
		return nil, ExperimentMergeAudit{}, branch.ErrConflict
	}
	for _, change := range plan.Applied {
		if change.Key != key {
			continue
		}
		if change.Before == nil || change.Before.Delete || change.After == nil || change.After.Delete {
			break
		}
		prior, old, err := OpenExperiment(ctx, a, target, key)
		if err != nil {
			return nil, ExperimentMergeAudit{}, err
		}
		candidate, next, err := OpenExperiment(ctx, a, source, key)
		if err != nil {
			return nil, ExperimentMergeAudit{}, err
		}
		audit, err := belief.AuditCounterexamples(ctx, old, next)
		if err != nil {
			return nil, ExperimentMergeAudit{}, err
		}
		beforeAlt, err := old.AssessPolicy(next.Policy())
		if err != nil {
			return nil, ExperimentMergeAudit{}, err
		}
		afterAlt, err := next.AssessPolicy(old.Policy())
		if err != nil {
			return nil, ExperimentMergeAudit{}, err
		}
		changed := func(x, y belief.Attribute) bool {
			return x != y || prior.Schema[x.Source][x.Field] != candidate.Schema[y.Source][y.Field]
		}
		return plan, ExperimentMergeAudit{
			TargetCommit: target.ID(), SourceCommit: source.ID(), Key: key,
			prior:          pinExperiment(target, key, prior, old),
			candidate:      pinExperiment(source, key, candidate, next),
			ScopeChanged:   changed(prior.Rule.If, candidate.Rule.If),
			OutcomeChanged: changed(prior.Rule.Then, candidate.Rule.Then),
			PolicyChanged:  prior.Policy != candidate.Policy,
			Before:         old.Verification(), After: next.Verification(), Counterexamples: audit,
			BeforeUnderCandidatePolicy: beforeAlt, AfterUnderPriorPolicy: afterAlt,
			PriorPolicy: old.Policy(), CandidatePolicy: next.Policy(),
		}, nil
	}
	// A retained, deleted or newly introduced answer has no replacement pair.
	return nil, ExperimentMergeAudit{}, belief.ErrInvalid
}

// CounterexampleCases returns archived evidence for at most perTransition
// records per distinct verdict pair involving a counterexample. Target is
// the prior interpretation and Source is its proposed replacement. Base
// is absent. No source payload is decoded for unsampled cases.
func (a ExperimentMergeAudit) CounterexampleCases(ctx context.Context, perTransition int) ([]ConflictTrace, error) {
	if perTransition < 1 || a.prior.judgment == nil || a.candidate.judgment == nil {
		return nil, belief.ErrInvalid
	}
	// Consult the immutable ledgers, never caller-editable report counts.
	before, after := a.prior.judgment.Verification(), a.candidate.judgment.Verification()
	if before.Discovery.Contradicts == 0 && before.Validation.Contradicts == 0 && after.Discovery.Contradicts == 0 && after.Validation.Contradicts == 0 {
		return nil, ctx.Err()
	}
	groups, err := belief.CompareAlternatives(ctx, nil, a.prior.judgment, a.candidate.judgment, perTransition)
	if err != nil {
		return nil, err
	}
	var keys []string
	for _, group := range groups {
		if group.Target == belief.Contradicts || group.Source == belief.Contradicts {
			keys = append(keys, group.Samples...)
		}
	}
	if len(keys) == 0 {
		return nil, ctx.Err()
	}
	review := ExperimentReview{target: a.prior, source: a.candidate}
	return review.ExplainCases(ctx, keys)
}
