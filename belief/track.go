package belief

import (
	"context"
	"encoding/json"
	"slices"
	"strings"

	"github.com/ChronoBrew/KairosFlux/evidence"
)

// Finding is a newly discovered or rechecked implication. An empty
// Impact.Before marks initial verification. Counterexamples are available
// from Belief, including the exact versions read.
type Finding struct {
	Rule   Implication
	Belief *Belief
	Impact Impact
}

// Track challenges previous judgments even when a new counterexample has
// removed them from discovery. New slots are filled in discovery rank order.
// The selector only sees discovery hypotheses. Persist Belief.ID for restart.
func (m Miner) Track(ctx context.Context, a evidence.Archive, s *evidence.Snapshot, domain string, policy Policy, limit int, previous []string, selectRule func(Implication) bool) ([]Finding, error) {
	if s == nil || a == nil || !valid(domain) || m.Decode == nil || !valid(m.Revision) || limit < 1 || len(previous) > limit || policy.MinDiscovery < 1 || policy.MinValidation < 1 {
		return nil, ErrInvalid
	}
	if _, ok := s.Sources()[domain]; !ok {
		return nil, ErrInvalid
	}
	out := make([]Finding, 0, len(previous))
	seen := map[string]bool{}
	// Findings from one round normally share a cut. Keep only the last
	// verified cut so mixed histories cannot retain an unbounded cache.
	var last *evidence.Snapshot
	resolve := func(pin string) (*evidence.Snapshot, error) {
		if last != nil && last.ID() == pin {
			return last, nil
		}
		var err error
		last, err = evidence.Open(ctx, a, pin)
		return last, err
	}
	for _, id := range previous {
		old, err := openPinned(ctx, a, id, m.Program(), resolve)
		if err != nil {
			return nil, err
		}
		h := old.Hypothesis()
		var r Implication
		if h.Domain != domain || old.rec.Policy != policy || seen[h.ID()] || json.Unmarshal(h.Parameters, &r) != nil {
			return nil, ErrInvalid
		}
		seen[h.ID()] = true
		next, impact, err := old.Advance(ctx, s)
		if err != nil {
			return nil, err
		}
		out = append(out, Finding{r, next, impact})
	}
	if len(out) == limit {
		return out, nil
	}
	proposals, err := m.Discover(ctx, s, domain, policy.MinDiscovery)
	if err != nil {
		return nil, err
	}
	for _, p := range proposals {
		if seen[p.Hypothesis.ID()] || selectRule != nil && !selectRule(p.Rule) {
			continue
		}
		b, err := Verify(ctx, a, s, p.Hypothesis, m.Program(), policy)
		if err != nil {
			return nil, err
		}
		out = append(out, Finding{p.Rule, b, Impact{After: b.Verification().State}})
		if len(out) == limit {
			break
		}
	}
	return out, nil
}

// Inspect decodes only the observed fields of a case, using the exact
// evidence behind its judgment. Missing values are omitted. In particular,
// an outside case does not expose the unobserved consequent.
func (m Miner) Inspect(b *Belief, key string) ([]Attribute, error) {
	rule, err := m.ruleFor(b)
	if err != nil {
		return nil, err
	}
	w, ok := b.Explain(key)
	if !ok {
		return nil, ErrInvalid
	}
	// Like Program, reuse the first decode only within this case.
	read := func(source string) (map[string]string, error) {
		for _, pin := range w.Pins {
			if pin.Source != source {
				continue
			}
			data, err := b.snapshot.Resolve(pin)
			if err != nil {
				return nil, err
			}
			return m.Decode(source, data)
		}
		return nil, nil
	}
	attrs, err := read(rule.If.Source)
	if err != nil {
		return nil, err
	}
	value, found := attrs[rule.If.Field]
	if !found {
		return nil, nil
	}
	out := []Attribute{{rule.If.Source, rule.If.Field, value}}
	if value != rule.If.Value {
		return out, nil
	}
	if rule.Then.Source != rule.If.Source {
		attrs, err = read(rule.Then.Source)
		if err != nil {
			return nil, err
		}
	}
	if value, ok := attrs[rule.Then.Field]; ok {
		out = append(out, Attribute{rule.Then.Source, rule.Then.Field, value})
	}
	return out, nil
}

func (m Miner) ruleFor(b *Belief) (Implication, error) {
	if b == nil || m.Decode == nil {
		return Implication{}, ErrInvalid
	}
	h := b.Hypothesis()
	var rule Implication
	if h.Operator != implication || h.Revision != m.Revision || json.Unmarshal(h.Parameters, &rule) != nil {
		return Implication{}, ErrInvalid
	}
	return rule, nil
}

// Gap identifies the first unavailable observation in a case. Witness.Missing
// distinguishes an absent source record from a pinned but undecodable field.
// The caller can use the pinned version for a conditional refresh.
type Gap struct {
	Source, Field string
	Witness       Witness
}

// Gaps returns unresolved cases in key order. Only the first missing field
// is requested: a missing antecedent cannot justify reading the consequent.
// Recompute after Advance to retire resolved requests. A low sample count
// or an incomplete inventory alone does not create a field request.
func (m Miner) Gaps(ctx context.Context, b *Belief, limit int) ([]Gap, error) {
	return m.gaps(ctx, b, limit, false)
}

func (m Miner) gaps(ctx context.Context, b *Belief, limit int, discoveryOnly bool) ([]Gap, error) {
	rule, err := m.ruleFor(b)
	if err != nil || limit < 1 {
		return nil, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b.result.Discovery.Unknown == 0 && (discoveryOnly || b.result.Validation.Unknown == 0) {
		return nil, nil
	}
	keys := make([]string, 0, len(b.unknown))
	for k := range b.unknown {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if discoveryOnly && ValidationKey(k) {
			continue
		}
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var gaps []Gap
	for _, k := range keys[:min(len(keys), limit)] {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		gap, err := m.gapAt(b, k, rule)
		if err != nil {
			return nil, err
		}
		gaps = append(gaps, *gap)
	}
	return gaps, nil
}

// GapAt identifies the current blocker on one unknown case, independent
// of its rank in any budgeted plan. Absent and decided cases have no gap.
func (m Miner) GapAt(b *Belief, k string) (*Gap, error) {
	rule, err := m.ruleFor(b)
	if err != nil {
		return nil, err
	}
	if b.rec.Trials[k].Verdict != Unknown {
		return nil, nil
	}
	return m.gapAt(b, k, rule)
}

func (m Miner) gapAt(b *Belief, k string, rule Implication) (*Gap, error) {
	field, err := m.gapFieldAt(b, k, rule)
	if err != nil {
		return nil, err
	}
	w, _ := b.Explain(k)
	return &Gap{field.Source, field.Field, w}, nil
}

func (m Miner) gapFieldAt(b *Belief, k string, rule Implication) (GapField, error) {
	field := rule.If
	if rule.If.Source != rule.Then.Source {
		// The program reads the second source only after a true antecedent.
		if b.ReadSourceAt(k, rule.Then.Source) {
			field = rule.Then
		}
	} else {
		attrs, err := m.Inspect(b, k)
		if err != nil {
			return GapField{}, err
		}
		if len(attrs) > 0 {
			if len(attrs) != 1 || attrs[0].Value != rule.If.Value {
				return GapField{}, ErrInvalid
			}
			field = rule.Then
		}
	}
	return GapField{field.Source, field.Field}, nil
}

// GapField identifies an unavailable input without exposing its payload.
type GapField struct{ Source, Field string }

// GapAvailability describes the evidence for an unresolved input.
type GapAvailability string

const (
	GapFieldUnavailable  GapAvailability = "field_unavailable"  // row present, no usable value
	GapRecordAbsent      GapAvailability = "record_absent"      // complete source
	GapRecordUnconfirmed GapAvailability = "record_unconfirmed" // incomplete or unavailable source
)

// GapAvailabilityAt classifies an already established field gap using the
// corresponding frozen source. It does not evaluate the field itself.
func GapAvailabilityAt(view evidence.SourceView, key string) GapAvailability {
	if _, ok := view.Lookup(key); ok {
		return GapFieldUnavailable
	}
	if view.Complete() {
		return GapRecordAbsent
	}
	return GapRecordUnconfirmed
}

// GapChange reports a different required field or a change in its
// record availability while both verdicts remain unknown.
type GapChange struct {
	Key                     string
	Before, After           GapField
	BeforeState, AfterState GapAvailability
}

// DiscoveryGapChanges tracks the first missing input between
// adjacent revisions. Only cases still unknown on both cuts are eligible.
// Validation keys are excluded before any evidence is decoded.
func (m Miner) DiscoveryGapChanges(ctx context.Context, prior, current *Belief) ([]GapChange, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rule, err := m.ruleFor(current)
	if err != nil || prior == nil || prior.ID() == "" || current.ParentID() != prior.ID() ||
		prior.Hypothesis().ID() != current.Hypothesis().ID() || prior.Policy() != current.Policy() || prior.snapshot.Scope() != current.snapshot.Scope() {
		return nil, ErrInvalid
	}
	if prior.result.Discovery.Unknown == 0 || current.result.Discovery.Unknown == 0 {
		return nil, nil
	}
	same := rule.If.Source == rule.Then.Source
	before, after := prior.Inventory(), current.Inventory()
	var out []GapChange
	small, other := current.unknown, prior.unknown
	if len(small) > len(other) {
		small, other = other, small
	}
	for k := range small {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if _, ok := other[k]; !ok || ValidationKey(k) {
			continue
		}
		if same {
			x, okX := before[rule.If.Source].Lookup(k)
			y, okY := after[rule.If.Source].Lookup(k)
			if okX && okY && x.PayloadHash == y.PayloadHash {
				continue
			}
		}
		x, err := m.gapFieldAt(prior, k, rule)
		if err != nil {
			return nil, err
		}
		y, err := m.gapFieldAt(current, k, rule)
		if err != nil {
			return nil, err
		}
		from, to := GapAvailabilityAt(before[x.Source], k), GapAvailabilityAt(after[y.Source], k)
		if x != y || from != to {
			out = append(out, GapChange{Key: k, Before: x, After: y, BeforeState: from, AfterState: to})
		}
	}
	slices.SortFunc(out, func(a, b GapChange) int { return strings.Compare(a.Key, b.Key) })
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
