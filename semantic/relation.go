package semantic

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

const operator = "kf:unique-reference:v1"

func (m Model) Hypothesis(r Relation) (belief.Hypothesis, error) {
	for _, end := range []Endpoint{r.From, r.To} {
		if !valid(end.Family.Source) || !valid(end.Family.Template) || !valid(end.Path) {
			return belief.Hypothesis{}, belief.ErrInvalid
		}
	}
	if r.From.Family.Source == r.To.Family.Source || !valid(m.Revision) || m.Decode == nil {
		return belief.Hypothesis{}, belief.ErrInvalid
	}
	data, err := json.Marshal(r)
	if err != nil {
		return belief.Hypothesis{}, err
	}
	return belief.Hypothesis{Domain: r.From.Family.Source, Operator: operator, Revision: m.Revision, Parameters: data}, nil
}

// Program reconstructs the target index from the exact cut, including on
// restart. Different target families in the same source do not create gaps.
func (m Model) Program() belief.IndexedProgram {
	return belief.IndexedProgram{
		Index: func(h belief.Hypothesis) (belief.IndexSpec, error) {
			var r Relation
			if json.Unmarshal(h.Parameters, &r) != nil {
				return belief.IndexSpec{}, belief.ErrInvalid
			}
			expected, err := m.Hypothesis(r)
			if err != nil || expected.ID() != h.ID() {
				return belief.IndexSpec{}, belief.ErrInvalid
			}
			target := r.To
			return belief.IndexSpec{Source: target.Family.Source, Extract: func(key string, payload []byte) (string, bool, error) {
				family, attrs, err := m.decode(target.Family.Source, key, payload)
				if err != nil {
					return "", false, err
				}
				if family != target.Family {
					return "", false, nil
				}
				return attrs[target.Path].Token, true, nil
			}}, nil
		},
		Program: belief.Program{Operator: operator, Revision: m.Revision, Compile: func(raw []byte) (belief.Check, error) {
			var r Relation
			if json.Unmarshal(raw, &r) != nil {
				return nil, belief.ErrInvalid
			}
			from := r.From
			return func(_ context.Context, c *belief.Case) (belief.Verdict, error) {
				data, ok := c.Payload(from.Family.Source)
				if !ok {
					return belief.Unknown, nil
				}
				family, attrs, err := m.decode(from.Family.Source, c.Key(), data)
				if err != nil {
					return "", err
				}
				if family != from.Family {
					return belief.Outside, nil
				}
				token := attrs[from.Path].Token
				if token == "" {
					return belief.Unknown, nil
				}
				return c.Unique(token), nil
			}, nil
		}},
	}
}

type Finding struct {
	Candidate    Candidate
	Belief       *belief.Belief
	NovelMatches int
}

// Study freezes the candidate set. A later discovery run may introduce
// competitors that did not exist when this study was created.
type Study struct {
	archive   evidence.Archive
	revision  string
	discovery Catalog
	findings  []Finding
	snapshot  *evidence.Snapshot
}

func (s Study) Findings() []Finding { return slices.Clone(s.findings) }
func (s Study) Discovery() Catalog {
	c := s.discovery
	c.Candidates = slices.Clone(c.Candidates)
	c.Entities = slices.Clone(c.Entities)
	for i, e := range c.Entities {
		fields := slices.Clone(e.Fields)
		for j, f := range fields {
			fields[j].Kinds = maps.Clone(f.Kinds)
		}
		c.Entities[i].Fields = fields
	}
	return c
}

func (m Model) Investigate(ctx context.Context, a evidence.Archive, s *evidence.Snapshot, domain string, minDistinct int, policy belief.Policy, limit int) (Study, error) {
	if a == nil || limit < 1 || policy.MinDiscovery < 1 || policy.MinValidation < 1 {
		return Study{}, belief.ErrInvalid
	}
	catalog, err := m.Discover(ctx, s, domain, minDistinct)
	if err != nil {
		return Study{}, err
	}
	out := Study{discovery: catalog, snapshot: s, archive: a, revision: m.Revision}
	for _, candidate := range catalog.Candidates[:min(limit, len(catalog.Candidates))] {
		h, err := m.Hypothesis(candidate.Relation)
		if err != nil {
			return Study{}, err
		}
		b, err := belief.Verify(ctx, a, s, h, m.Program(), policy)
		if err != nil {
			return Study{}, err
		}
		out.findings = append(out.findings, Finding{candidate, b, b.NovelMatches()})
	}
	return out, nil
}

var ErrAmbiguous = errors.New("semantic: competing or untested references")
var ErrRepeated = errors.New("semantic: validation repeated only discovery identifiers")
var ErrUnverified = errors.New("semantic: no supported reference")

// Resolve requires one supported hypothesis and actual refutations for
// every other discovered target of this endpoint. Ranking is not a tiebreaker.
func (s Study) Resolve(from Endpoint, key string) (Relation, belief.Witness, error) {
	chosen, err := s.winner(from)
	if err != nil {
		return Relation{}, belief.Witness{}, err
	}
	w, ok := chosen.Belief.Explain(key)
	if !ok || w.Verdict != belief.Supports || w.Match == nil || w.Match.Count != 1 {
		return Relation{}, belief.Witness{}, ErrUnverified
	}
	return chosen.Candidate.Relation, w, nil
}

// Advance retains the original discovery statistics and challenges the
// same candidates on a new snapshot. Impacts follow Findings order.
func (s Study) Advance(ctx context.Context, snapshot *evidence.Snapshot) (Study, []belief.Impact, error) {
	if snapshot == nil || s.snapshot == nil {
		return Study{}, nil, belief.ErrInvalid
	}
	if len(s.findings) == 0 {
		if _, err := s.snapshot.Diff(snapshot); err != nil {
			return Study{}, nil, err
		}
	}
	next := Study{discovery: s.discovery, snapshot: snapshot, archive: s.archive, revision: s.revision}
	var impacts []belief.Impact
	for _, f := range s.findings {
		b, r, err := f.Belief.Advance(ctx, snapshot)
		if err != nil {
			return Study{}, nil, err
		}
		next.findings = append(next.findings, Finding{f.Candidate, b, b.NovelMatches()})
		impacts = append(impacts, r)
	}
	return next, impacts, nil
}

// Prediction is a precise target revision predicted by one supported relation.
type Prediction struct {
	Via    Endpoint
	Target evidence.Ref
}
type Disagreement struct {
	Subject     evidence.Ref
	Predictions []Prediction
}

// Distinguish returns an actual case where competing supported references
// disagree about the destination. It never chooses which interpretation wins.
// A false result means no such witness among the tested candidates.
func (s Study) Distinguish(ctx context.Context, from Endpoint) (Disagreement, bool, error) {
	var rivals []Finding
	for _, f := range s.findings {
		if f.Candidate.Relation.From == from && f.Belief.Verification().State == belief.Supported {
			rivals = append(rivals, f)
		}
	}
	if len(rivals) < 2 {
		return Disagreement{}, false, nil
	}
	for _, key := range s.snapshot.Sources()[from.Family.Source].Keys() {
		if err := ctx.Err(); err != nil {
			return Disagreement{}, false, err
		}
		var d Disagreement
		differs := false
		for _, r := range rivals {
			w, ok := r.Belief.Explain(key)
			if !ok || w.Verdict != belief.Supports {
				continue
			}
			d.Subject = w.Pins[0]
			pred := Prediction{r.Candidate.Relation.To, w.Pins[1]}
			if len(d.Predictions) > 0 && pred.Target != d.Predictions[0].Target {
				differs = true
			}
			d.Predictions = append(d.Predictions, pred)
		}
		if differs {
			return d, true, nil
		}
	}
	return Disagreement{}, false, nil
}

func (s Study) winner(from Endpoint) (*Finding, error) {
	var chosen *Finding
	unresolved := false
	for i, c := range s.discovery.Candidates {
		if c.Relation.From != from {
			continue
		}
		if i >= len(s.findings) {
			unresolved = true
			continue
		}
		f := &s.findings[i]
		switch f.Belief.Verification().State {
		case belief.Refuted:
			continue
		case belief.Supported:
			if chosen != nil {
				unresolved = true
			}
			chosen = f
		default:
			unresolved = true
		}
	}
	if chosen == nil {
		return nil, ErrUnverified
	}
	if unresolved {
		return nil, ErrAmbiguous
	}
	if chosen.NovelMatches == 0 {
		return nil, ErrRepeated
	}
	return chosen, nil
}
