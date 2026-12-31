package belief

import (
	"cmp"
	"context"
	"slices"

	"github.com/ChronoBrew/KairosFlux/evidence"
)

// RefreshRequest groups unresolved observations that share a source record.
// Pin is nil for an absent record. Absence is not a write precondition:
// adapters must establish the current version before inserting anything.
type RefreshRequest struct {
	Snapshot, Source, Key string
	Pin                   *evidence.Ref
	Needs                 []RefreshNeed
}

type RefreshNeed struct {
	BeliefID, Field string
}

// PlanRefresh ranks records by the number of distinct judgments they could
// inform. It reads one frozen round, never using validation outcomes to
// propose rules. Replan after each batch so resolved requests disappear.
// The budget limits records returned, not observations inspected.
func (m Miner) PlanRefresh(ctx context.Context, findings []Finding, budget int) ([]RefreshRequest, error) {
	if budget < 1 || m.Decode == nil || !valid(m.Revision) {
		return nil, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	inputs := make([]RefreshInput, len(findings))
	for i, f := range findings {
		inputs[i] = RefreshInput{Miner: m, Belief: f.Belief}
	}
	return PlanRefreshAcross(ctx, inputs, budget)
}

// RefreshInput binds each interpretation to its own decoder.
type RefreshInput struct {
	Miner  Miner
	Belief *Belief
}

// PlanRefreshAcross combines missing observations across schema revisions
// on one snapshot. Apply the budget only after grouping all interpretations.
func PlanRefreshAcross(ctx context.Context, inputs []RefreshInput, budget int) ([]RefreshRequest, error) {
	return planRefreshAcross(ctx, inputs, budget, false)
}

// PlanDiscoveryRefreshAcross filters validation before decoding and ranking.
func PlanDiscoveryRefreshAcross(ctx context.Context, inputs []RefreshInput, budget int) ([]RefreshRequest, error) {
	return planRefreshAcross(ctx, inputs, budget, true)
}
func planRefreshAcross(ctx context.Context, inputs []RefreshInput, budget int, discoveryOnly bool) ([]RefreshRequest, error) {
	if budget < 1 {
		return nil, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	type recordKey struct{ source, key string }
	grouped := map[recordKey]*RefreshRequest{}
	seen := map[string]bool{}
	var snapshot string
	for _, input := range inputs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		m, b := input.Miner, input.Belief
		if b == nil || b.ID() == "" || m.Decode == nil || !valid(m.Revision) || m.Revision != b.rec.Hypothesis.Revision || snapshot != "" && snapshot != b.SnapshotID() {
			return nil, ErrInvalid
		}
		snapshot = b.SnapshotID()
		if seen[b.ID()] {
			continue
		}
		seen[b.ID()] = true
		gaps, err := m.gaps(ctx, b, max(1, len(b.rec.Trials)), discoveryOnly)
		if err != nil {
			return nil, err
		}
		for _, gap := range gaps {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			key := recordKey{gap.Source, gap.Witness.Key}
			r := grouped[key]
			if r == nil {
				r = &RefreshRequest{Snapshot: snapshot, Source: key.source, Key: key.key}
				for _, pin := range gap.Witness.Pins {
					if pin.Source == key.source {
						r.Pin = &pin
						break
					}
				}
				if r.Pin == nil && !slices.Contains(gap.Witness.Missing, key.source) {
					return nil, ErrInvalid
				}
				grouped[key] = r
			}
			r.Needs = append(r.Needs, RefreshNeed{b.ID(), gap.Field})
		}
	}
	out := make([]RefreshRequest, 0, len(grouped))
	for _, r := range grouped {
		slices.SortFunc(r.Needs, func(a, b RefreshNeed) int { return cmp.Compare(a.BeliefID, b.BeliefID) })
		out = append(out, *r)
	}
	slices.SortFunc(out, func(a, b RefreshRequest) int {
		return cmp.Or(cmp.Compare(len(b.Needs), len(a.Needs)), cmp.Compare(a.Source, b.Source), cmp.Compare(a.Key, b.Key))
	})
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(out) > budget {
		out = slices.Clone(out[:budget])
	}
	return out, nil
}

// Inventory returns a private map of frozen source views, independent of
// which records the judgment read. Use Explain for actual dependencies.
func (b *Belief) Inventory() map[string]evidence.SourceView {
	if b == nil || b.snapshot == nil {
		return nil
	}
	return b.snapshot.Sources()
}

// VerdictAt avoids constructing witnesses for resolved refresh requests.
func (b *Belief) VerdictAt(key string) (Verdict, bool) {
	if b == nil {
		return "", false
	}
	t, ok := b.rec.Trials[key]
	return t.Verdict, ok
}
