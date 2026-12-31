package belief

import (
	"cmp"
	"context"
	"encoding/json"
	"maps"
	"slices"
	"unicode/utf8"

	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

// Explore exposes only discovery cases to a proposer. It never resolves the
// payload of a validation key. Callers may implement their own candidate miner.
func Explore(ctx context.Context, s *evidence.Snapshot, domain string, visit func(*Case) error) error {
	if s == nil || visit == nil {
		return ErrInvalid
	}
	view, ok := s.Sources()[domain]
	if !ok {
		return ErrInvalid
	}
	graph, err := dependency.Build(ctx, dependency.Input{Snapshot: s})
	if err != nil {
		return err
	}
	for _, k := range view.Keys() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if ValidationKey(k) {
			continue
		}
		_, err := graph.Observe(func(v *dependency.View) error { return visit(&Case{key: k, view: v}) })
		if err != nil {
			return err
		}
	}
	return ctx.Err()
}

// Attribute is a categorical observation. Absent fields are unknown, whereas
// an empty string is an observed value.
type Attribute struct{ Source, Field, Value string }
type Implication struct{ If, Then Attribute }

type Proposal struct {
	Hypothesis Hypothesis
	Snapshot   string
	Rule       Implication
	Support    int
}

// Miner discovers exact conditional relationships between named attributes
// over sources aligned by case key. Decode may select a small feature set.
type Miner struct {
	Revision string
	Decode   func(source string, payload []byte) (map[string]string, error)
}

const implication = "kf:implication:v1"

func (m Miner) attributes(c *Case, source string) (map[string]string, error) {
	data, ok := c.Payload(source)
	if !ok {
		return nil, nil
	}
	attrs, err := m.Decode(source, data)
	if err != nil {
		return nil, err
	}
	for name, value := range attrs {
		if !valid(name) || !utf8.ValidString(value) {
			return nil, ErrInvalid
		}
	}
	return attrs, nil
}

// Program interprets a declarative implication. An explicit mismatch is a
// counterexample. Missing observations never count as a mismatch.
func (m Miner) Program() Program {
	return Program{Operator: implication, Revision: m.Revision, Compile: func(raw []byte) (Check, error) {
		check, err := m.compileImplication(raw)
		if err != nil {
			return nil, err
		}
		return func(_ context.Context, c *Case) (Verdict, error) {
			v, _, err := check(c)
			return v, err
		}, nil
	}}
}

// Capture the first unavailable field during the actual evaluation, including
// when both predicates read the same record.
func (m Miner) compileImplication(raw []byte) (func(*Case) (Verdict, GapField, error), error) {
	var r Implication
	if m.Decode == nil || json.Unmarshal(raw, &r) != nil || !valid(r.If.Source) || !valid(r.Then.Source) || !valid(r.If.Field) || !valid(r.Then.Field) || r.If.Source == r.Then.Source && r.If.Field == r.Then.Field {
		return nil, ErrInvalid
	}
	return func(c *Case) (Verdict, GapField, error) {
		attrs, err := m.attributes(c, r.If.Source)
		if err != nil {
			return "", GapField{}, err
		}
		x, ok := attrs[r.If.Field]
		if !ok {
			return Unknown, GapField{r.If.Source, r.If.Field}, nil
		}
		if x != r.If.Value {
			return Outside, GapField{}, nil
		}
		if r.Then.Source != r.If.Source {
			attrs, err = m.attributes(c, r.Then.Source)
			if err != nil {
				return "", GapField{}, err
			}
		}
		y, ok := attrs[r.Then.Field]
		if !ok {
			return Unknown, GapField{r.Then.Source, r.Then.Field}, nil
		}
		if y != r.Then.Value {
			return Contradicts, GapField{}, nil
		}
		return Supports, GapField{}, nil
	}, nil
}

// Discover retains X => Y when every occurrence of X has Y and at least
// one observed value of Y's field differs elsewhere. It never uses holdout
// results to rank, suppress or rewrite a hypothesis.
func (m Miner) Discover(ctx context.Context, s *evidence.Snapshot, domain string, minSupport int) ([]Proposal, error) {
	if m.Decode == nil || !valid(m.Revision) || s == nil || minSupport < 1 {
		return nil, ErrInvalid
	}
	names := slices.Sorted(maps.Keys(s.Sources()))
	type column struct{ source, field string }
	// For each antecedent, retain only the intersection of attributes seen
	// on its rows. Once a candidate fails, later examples cannot revive it.
	type candidates struct {
		count  int
		common map[Attribute]bool
	}
	byCondition := map[Attribute]*candidates{}
	first := map[column]string{}
	varied := map[column]bool{}
	err := Explore(ctx, s, domain, func(c *Case) error {
		var conditions []Attribute
		row := map[Attribute]bool{}
		for _, source := range names {
			attrs, err := m.attributes(c, source)
			if err != nil {
				return err
			}
			for field, value := range attrs {
				a := Attribute{source, field, value}
				col := column{source, field}
				if prev, seen := first[col]; !seen {
					first[col] = value
				} else if prev != value {
					varied[col] = true
				}
				row[a] = true
				if source == domain {
					conditions = append(conditions, a)
				}
			}
		}
		for _, x := range conditions {
			if err := ctx.Err(); err != nil {
				return err
			}
			group := byCondition[x]
			if group == nil {
				group = &candidates{common: maps.Clone(row)}
				delete(group.common, x)
				byCondition[x] = group
			} else {
				for y := range group.common {
					if !row[y] {
						delete(group.common, y)
					}
				}
			}
			group.count++
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	var out []Proposal
	for x, group := range byCondition {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if group.count < minSupport {
			continue
		}
		for y := range group.common {
			if !varied[column{y.Source, y.Field}] {
				continue
			}
			p, err := m.proposal(s, Implication{x, y}, group.count)
			if err != nil {
				return nil, err
			}
			out = append(out, p)
		}
	}
	slices.SortFunc(out, func(a, b Proposal) int {
		if a.Support != b.Support {
			return cmp.Compare(b.Support, a.Support)
		}
		return slices.Compare(a.Hypothesis.Parameters, b.Hypothesis.Parameters)
	})
	return out, nil
}

func (m Miner) proposal(s *evidence.Snapshot, r Implication, support int) (Proposal, error) {
	data, err := json.Marshal(r)
	if err != nil {
		return Proposal{}, err
	}
	h := Hypothesis{Domain: r.If.Source, Operator: implication, Revision: m.Revision, Parameters: data}
	return Proposal{Hypothesis: h, Rule: r, Snapshot: s.ID(), Support: support}, nil
}

// Investigation keeps the discovery claim and its independent challenge
// together, including candidates that failed verification.
type Investigation struct {
	Proposal Proposal
	Belief   *Belief
}

// Investigate ranks on discovery data alone and fixes the budget before
// examining validation results. No refuted candidate is dropped or replaced.
func (m Miner) Investigate(ctx context.Context, a evidence.Archive, s *evidence.Snapshot, domain string, policy Policy, limit int) ([]Investigation, error) {
	if limit < 1 || policy.MinValidation < 1 || a == nil {
		return nil, ErrInvalid
	}
	proposals, err := m.Discover(ctx, s, domain, policy.MinDiscovery)
	if err != nil {
		return nil, err
	}
	proposals = proposals[:min(limit, len(proposals))]
	out := make([]Investigation, 0, len(proposals))
	for _, proposal := range proposals {
		b, err := Verify(ctx, a, s, proposal.Hypothesis, m.Program(), policy)
		if err != nil {
			return nil, err
		}
		out = append(out, Investigation{proposal, b})
	}
	return out, nil
}

func (m Miner) explicitRule(s *evidence.Snapshot, r Implication) (Proposal, error) {
	if s == nil {
		return Proposal{}, ErrInvalid
	}
	for _, attr := range []Attribute{r.If, r.Then} {
		if !valid(attr.Source) || !valid(attr.Field) || !utf8.ValidString(attr.Value) {
			return Proposal{}, ErrInvalid
		}
	}
	if _, ok := s.Sources()[r.If.Source]; !ok {
		return Proposal{}, ErrInvalid
	}
	return m.proposal(s, r, 0)
}

// TestRule checks an explicit hypothesis even if discovery would discard it
// because of a counterexample. The caller is responsible for rule selection.
func (m Miner) TestRule(ctx context.Context, a evidence.Archive, s *evidence.Snapshot, r Implication, p Policy) (*Belief, error) {
	proposal, err := m.explicitRule(s, r)
	if err != nil {
		return nil, err
	}
	return Verify(ctx, a, s, proposal.Hypothesis, m.Program(), p)
}

// PreviewRule evaluates a frozen proposal on both cohorts without writing
// a judgment. Check the exact schema and rule identity before reading cases.
func (m Miner) PreviewRule(ctx context.Context, s *evidence.Snapshot, r Implication, p Policy, hypothesisID string) (Verification, error) {
	b, err := m.previewRule(ctx, s, r, p, hypothesisID)
	if err != nil {
		return Verification{}, err
	}
	return b.result, nil
}

func (m Miner) previewRule(ctx context.Context, s *evidence.Snapshot, r Implication, p Policy, hypothesisID string) (*Belief, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	proposal, err := m.frozenRule(s, r, hypothesisID)
	if err != nil {
		return nil, err
	}
	b, err := evaluateCut(ctx, s, proposal.Hypothesis, m.Program(), p)
	if err != nil {
		return nil, err
	}
	b.decide()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return b, nil
}

func (m Miner) frozenRule(s *evidence.Snapshot, r Implication, id string) (Proposal, error) {
	proposal, err := m.explicitRule(s, r)
	if err != nil {
		return Proposal{}, err
	}
	if !valid(m.Revision) || proposal.Hypothesis.ID() != id {
		return Proposal{}, ErrInvalid
	}
	return proposal, nil
}

// CaseEvidence records both interpretations' actual reads on one frozen row.
type CaseEvidence struct {
	Reference, Candidate Witness
}

// PreviewEvidence evaluates only requested discovery keys. Repeated keys
// share evaluation, never the returned slices. No judgment is published.
func (m Miner) PreviewEvidence(ctx context.Context, prior *Belief, r Implication, id string, keys []string) ([]CaseEvidence, error) {
	if prior == nil || prior.ID() == "" || prior.rec.Hypothesis.Domain != r.If.Source || len(keys) == 0 {
		return nil, ErrInvalid
	}
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if _, ok := prior.VerdictAt(key); !ok || ValidationKey(key) {
			return nil, ErrInvalid
		}
	}
	s := prior.snapshot
	proposal, err := m.frozenRule(s, r, id)
	if err != nil {
		return nil, err
	}
	check, err := m.Program().Compile(proposal.Hypothesis.Parameters)
	if err != nil {
		return nil, err
	}
	graph, err := dependency.Build(ctx, dependency.Input{Snapshot: s})
	if err != nil {
		return nil, err
	}
	// Keep the partial ledger private. It cannot establish a population verdict.
	b := Belief{check: check, snapshot: s, used: map[string]int{}, rec: record{Hypothesis: proposal.Hypothesis, Snapshot: s.ID(), Trials: map[string]trial{}}}
	out := make([]CaseEvidence, len(keys))
	for i, key := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if _, ok := b.VerdictAt(key); !ok {
			if err := b.test(ctx, graph, key); err != nil {
				return nil, err
			}
		}
		out[i].Reference, _ = prior.Explain(key)
		out[i].Candidate, _ = b.Explain(key)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
