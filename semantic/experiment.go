package semantic

import (
	"context"
	"encoding/json"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/branch"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

// Experiment is one interpretation of a question on a frozen evidence cut.
// Use the same claim key across forks so divergent answers conflict on merge.
type Experiment struct {
	Schema ContextSchema
	Rule   belief.Implication
	Policy belief.Policy
}

// Stage verifies on the branch's own cut, archiving the trial but leaving
// the named head unchanged until Plan.Apply. Use the branch's archive.
func (x Experiment) Stage(ctx context.Context, a evidence.Archive, head *branch.Branch, actor, key string) (*branch.Plan, *belief.Belief, error) {
	if head == nil {
		return nil, nil, belief.ErrInvalid
	}
	m, err := x.Schema.Miner()
	if err != nil {
		return nil, nil, err
	}
	sources := head.Snapshot().Sources()
	for _, attr := range []belief.Attribute{x.Rule.If, x.Rule.Then} {
		if _, ok := x.Schema[attr.Source][attr.Field]; !ok {
			return nil, nil, belief.ErrInvalid
		}
		if _, ok := sources[attr.Source]; !ok {
			return nil, nil, belief.ErrInvalid
		}
	}
	b, err := m.TestRule(ctx, a, head.Snapshot(), x.Rule, x.Policy)
	if err != nil {
		return nil, nil, err
	}
	plan, err := x.stageVerified(ctx, head, actor, key, b)
	return plan, b, err
}

func (x Experiment) stageVerified(ctx context.Context, head *branch.Branch, actor, key string, b *belief.Belief) (*branch.Plan, error) {
	data, err := json.Marshal(x.Schema)
	if err != nil {
		return nil, err
	}
	return b.StageWithContext(ctx, head, actor, key, data)
}

// OpenExperiment reconstructs the schema from the claim and verifies its
// revision against the archived judgment, including on historical checkouts.
func OpenExperiment(ctx context.Context, a evidence.Archive, head *branch.Branch, key string) (Experiment, *belief.Belief, error) {
	schema, input, err := openExperimentInput(ctx, a, head, key)
	if err != nil {
		return Experiment{}, nil, err
	}
	b := input.Belief
	var rule belief.Implication
	if json.Unmarshal(b.Hypothesis().Parameters, &rule) != nil {
		return Experiment{}, nil, belief.ErrInvalid
	}
	return Experiment{schema, rule, b.Policy()}, b, nil
}

// ReplayExperiment stages a prior interpretation on a different evidence cut.
// Both branches must share an archive. The caller chooses the order of cuts:
// source positions are opaque and do not establish chronological ordering.
// Fork a clean target for each competing interpretation. An existing claim
// (even a tombstone) must be resolved explicitly, never overwritten by replay.
func ReplayExperiment(ctx context.Context, a evidence.Archive, source, target *branch.Branch, actor, key string) (*branch.Plan, belief.Finding, error) {
	if source == nil || target == nil || source.Snapshot() == nil || target.Snapshot() == nil || source.Snapshot().ID() == target.Snapshot().ID() {
		return nil, belief.Finding{}, belief.ErrInvalid
	}
	if target.Claim(key) != nil {
		return nil, belief.Finding{}, branch.ErrConflict
	}
	x, old, err := OpenExperiment(ctx, a, source, key)
	if err != nil {
		return nil, belief.Finding{}, err
	}
	if err := x.checkPortable(ctx, source, key, old); err != nil {
		return nil, belief.Finding{}, err
	}
	next, impact, err := old.Advance(ctx, target.Snapshot())
	if err != nil {
		return nil, belief.Finding{}, err
	}
	plan, err := x.stageVerified(ctx, target, actor, key, next)
	if err != nil {
		return nil, belief.Finding{}, err
	}
	return plan, belief.Finding{Rule: x.Rule, Belief: next, Impact: impact}, nil
}

func openExperimentInput(ctx context.Context, a evidence.Archive, head *branch.Branch, key string) (ContextSchema, belief.RefreshInput, error) {
	var claim struct{ Context ContextSchema }
	if head == nil {
		return nil, belief.RefreshInput{}, belief.ErrInvalid
	}
	raw, ok := head.Get(key)
	if !ok || json.Unmarshal(raw, &claim) != nil {
		return nil, belief.RefreshInput{}, belief.ErrInvalid
	}
	m, err := claim.Context.Miner()
	if err != nil {
		return nil, belief.RefreshInput{}, err
	}
	b, err := belief.FromBranch(ctx, a, head, key, m.Program())
	if err != nil {
		return nil, belief.RefreshInput{}, err
	}

	return claim.Context, belief.RefreshInput{Miner: m, Belief: b}, nil
}

// PlanExperimentRefresh ranks missing source records across forks of the
// same question. Aliases of the same archived judgment count only once.
// The result is advisory: no source record or branch is modified.
func PlanExperimentRefresh(ctx context.Context, a evidence.Archive, heads []*branch.Branch, key string, budget int) ([]belief.RefreshRequest, error) {
	if a == nil || budget < 1 || len(heads) == 0 || heads[0] == nil {
		return nil, belief.ErrInvalid
	}
	seen := make(map[string]bool, len(heads))
	inputs := make([]belief.RefreshInput, 0, len(heads))
	for _, h := range heads {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if h == nil || h.Snapshot() == nil || h.Snapshot().ID() != heads[0].Snapshot().ID() {
			return nil, belief.ErrInvalid
		}
		if seen[h.ID()] {
			continue
		}
		seen[h.ID()] = true
		_, input, err := openExperimentInput(ctx, a, h, key)
		if err != nil {
			return nil, err
		}
		inputs = append(inputs, input)
	}
	return belief.PlanRefreshAcross(ctx, inputs, budget)
}

func (x Experiment) checkPortable(ctx context.Context, head *branch.Branch, key string, b *belief.Belief) error {
	data, err := json.Marshal(x.Schema)
	if err != nil {
		return err
	}
	return b.CheckPortableClaim(ctx, head, key, data)
}
