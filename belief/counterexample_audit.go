package belief

import "context"

// CounterexampleOrigins partitions newly introduced counterexamples by
// their reference verdict. An unknown or out-of-scope case never supplied
// positive evidence for the reference.
type CounterexampleOrigins struct {
	FromSupport, FromUnknown, FromOutside int
}

// CounterexampleAudit tracks the fate of a fixed population of prior
// counterexamples when the interpretation changes. Supports means only
// that the NEW rule fits the case. Outside and Unknown are not corrections.
type CounterexampleAudit struct {
	Prior, Candidate      string
	Discovery, Validation Counts
	// Introduced counts cases newly contradicted by the candidate,
	// including newly covered cases. It is separate from the prior cohort.
	IntroducedDiscovery, IntroducedValidation int
	DiscoveryOrigins, ValidationOrigins       CounterexampleOrigins
}

// AuditCounterexamples compares two interpretations over exactly the same
// evidence. Use Advance instead when the evidence itself changed.
func AuditCounterexamples(ctx context.Context, prior, candidate *Belief) (CounterexampleAudit, error) {
	if prior == nil || candidate == nil || prior.ID() == "" || candidate.ID() == "" || prior.SnapshotID() != candidate.SnapshotID() || prior.rec.Hypothesis.Domain != candidate.rec.Hypothesis.Domain {
		return CounterexampleAudit{}, ErrInvalid
	}
	return auditTrials(ctx, prior, candidate)
}

// PreviewAgainst checks a proposed rule on the reference's frozen evidence
// and accounts for every prior counterexample in each cohort. Candidate is
// empty in the audit because the preview never publishes a revision.
func (m Miner) PreviewAgainst(ctx context.Context, prior *Belief, r Implication, p Policy, hypothesisID string) (Verification, CounterexampleAudit, error) {
	if prior == nil || prior.ID() == "" || prior.rec.Hypothesis.Domain != r.If.Source {
		return Verification{}, CounterexampleAudit{}, ErrInvalid
	}
	candidate, err := m.previewRule(ctx, prior.snapshot, r, p, hypothesisID)
	if err != nil {
		return Verification{}, CounterexampleAudit{}, err
	}
	audit, err := auditTrials(ctx, prior, candidate)
	if err != nil {
		return Verification{}, CounterexampleAudit{}, err
	}
	return candidate.result, audit, nil
}

// Both judgments must cover the same domain on the same immutable cut.
func auditTrials(ctx context.Context, prior, candidate *Belief) (CounterexampleAudit, error) {
	if err := ctx.Err(); err != nil {
		return CounterexampleAudit{}, err
	}
	// Every new counterexample is either retained or introduced.
	// Start with all of them, then subtract the retained intersection.
	out := CounterexampleAudit{
		Prior: prior.ID(), Candidate: candidate.ID(),
		IntroducedDiscovery:  candidate.result.Discovery.Contradicts,
		IntroducedValidation: candidate.result.Validation.Contradicts,
	}
	// If the reference has no unknowns or exclusions, every introduced
	// contradiction necessarily came from a support. Preserve the constant
	// time path for a fully supported reference.
	d, v := prior.result.Discovery, prior.result.Validation
	if d.Contradicts == 0 && v.Contradicts == 0 &&
		(out.IntroducedDiscovery == 0 || d.Unknown+d.Outside == 0) &&
		(out.IntroducedValidation == 0 || v.Unknown+v.Outside == 0) {
		out.DiscoveryOrigins.FromSupport = out.IntroducedDiscovery
		out.ValidationOrigins.FromSupport = out.IntroducedValidation
		return out, nil
	}
	for key, old := range prior.rec.Trials {
		if err := ctx.Err(); err != nil {
			return CounterexampleAudit{}, err
		}
		if old.Verdict != Contradicts {
			// Derive the support remainder below. Only look up possible
			// changes in coverage, not every previously supported case.
			if old.Verdict == Supports || candidate.rec.Trials[key].Verdict != Contradicts {
				continue
			}
			origins := &out.DiscoveryOrigins
			if ValidationKey(key) {
				origins = &out.ValidationOrigins
			}
			switch old.Verdict {
			case Unknown:
				origins.FromUnknown++
			case Outside:
				origins.FromOutside++
			default:
				return CounterexampleAudit{}, ErrInvalid
			}
			continue
		}
		counts := &out.Discovery
		if ValidationKey(key) {
			counts = &out.Validation
		}
		switch candidate.rec.Trials[key].Verdict {
		case Supports:
			counts.Supports++
		case Contradicts:
			counts.Contradicts++
		case Unknown:
			counts.Unknown++
		case Outside:
			counts.Outside++
		default:
			return CounterexampleAudit{}, ErrInvalid
		}
	}
	out.IntroducedDiscovery -= out.Discovery.Contradicts
	out.IntroducedValidation -= out.Validation.Contradicts
	out.DiscoveryOrigins.FromSupport = out.IntroducedDiscovery - out.DiscoveryOrigins.FromUnknown - out.DiscoveryOrigins.FromOutside
	out.ValidationOrigins.FromSupport = out.IntroducedValidation - out.ValidationOrigins.FromUnknown - out.ValidationOrigins.FromOutside
	return out, nil
}

// AssessPolicy applies different support thresholds to this immutable
// ledger without publishing a new judgment or changing its evidence.
func (b *Belief) AssessPolicy(policy Policy) (Verification, error) {
	if b == nil || b.ID() == "" || policy.MinDiscovery < 1 || policy.MinValidation < 1 {
		return Verification{}, ErrInvalid
	}
	preview := *b
	preview.rec.Policy = policy
	preview.decide()
	return preview.result, nil
}

// CounterexampleCase compares a reference (Left) with a candidate (Right)
// on one discovery record from the same snapshot.
type CounterexampleCase struct {
	Key      string
	Verdicts VerdictPair
}

// PreviewCounterexamples samples up to perPair discovery keys for each
// verdict pair involving a contradiction. The result is ordered by key.
// Validation rows are excluded before decoding, even for unpublished rules.
func (m Miner) PreviewCounterexamples(ctx context.Context, prior *Belief, r Implication, hypothesisID string, perPair int) ([]CounterexampleCase, error) {
	if perPair < 1 {
		return nil, ErrInvalid
	}
	var out []CounterexampleCase
	counts := map[VerdictPair]int{}
	err := m.visitCandidate(ctx, prior, r, hypothesisID, nil, func(c *Case, pair VerdictPair, _ GapField) error {
		if pair.Left != Contradicts && pair.Right != Contradicts {
			return nil
		}
		if counts[pair] < perPair {
			counts[pair]++
			out = append(out, CounterexampleCase{Key: c.Key(), Verdicts: pair})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (m Miner) visitCandidate(ctx context.Context, prior *Belief, r Implication, hypothesisID string, include func(string, Verdict) bool, visit func(*Case, VerdictPair, GapField) error) error {
	if prior == nil || prior.ID() == "" || prior.rec.Hypothesis.Domain != r.If.Source {
		return ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	proposal, err := m.frozenRule(prior.snapshot, r, hypothesisID)
	if err != nil {
		return err
	}
	check, err := m.compileImplication(proposal.Hypothesis.Parameters)
	if err != nil {
		return err
	}
	return Explore(ctx, prior.snapshot, r.If.Source, func(c *Case) error {
		old, ok := prior.VerdictAt(c.Key())
		if !ok {
			return ErrInvalid
		}
		if include != nil && !include(c.Key(), old) {
			return nil
		}
		current, field, err := check(c)
		if err != nil {
			return err
		}
		if c.missing {
			current = Unknown
		}
		return visit(c, VerdictPair{Left: old, Right: current}, field)
	})
}

// CandidateGap groups discovery cases blocked on the same first field.
// MissingRecord distinguishes a failed source lookup from a pinned record
// with no decoded value. Count covers the group, Keys is a bounded sample.
type CandidateGap struct {
	Field         GapField
	Reference     Verdict
	MissingRecord bool
	Count         int
	Keys          []string
}

// PreviewGaps reports unknown candidate outcomes, including lost support
// and unresolved prior contradictions, without reading validation payloads.
func (m Miner) PreviewGaps(ctx context.Context, prior *Belief, r Implication, hypothesisID string, perGroup int) ([]CandidateGap, error) {
	if perGroup < 1 {
		return nil, ErrInvalid
	}
	type group struct {
		field     GapField
		reference Verdict
		missing   bool
	}
	indices := map[group]int{}
	var out []CandidateGap
	err := m.visitCandidate(ctx, prior, r, hypothesisID, nil, func(c *Case, pair VerdictPair, field GapField) error {
		if pair.Right != Unknown {
			return nil
		}
		g := group{field, pair.Left, c.missing}
		i, ok := indices[g]
		if !ok {
			i = len(out)
			indices[g] = i
			out = append(out, CandidateGap{Field: field, Reference: pair.Left, MissingRecord: c.missing})
		}
		out[i].Count++
		if len(out[i].Keys) < perGroup {
			out[i].Keys = append(out[i].Keys, c.Key())
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// CandidateImpact separates the two discovery cohorts used to decide whether
// to follow a challenger. Both counts describe the candidate on the reference cut.
// NewFailures contains only reference contradictions absent as contradictions
// in the parent. PriorSupport covers every current reference support.
type CandidateImpact struct {
	FromSnapshot, Snapshot    string
	NewFailures, PriorSupport Counts
	Samples                   []CounterexampleCase
}

// PreviewImpact follows the reference's verified parent. It never substitutes
// an empty history for a missing parent. Samples are bounded per verdict pair.
func (m Miner) PreviewImpact(ctx context.Context, prior *Belief, r Implication, hypothesisID string, perPair int) (CandidateImpact, error) {
	if perPair < 1 {
		return CandidateImpact{}, ErrInvalid
	}
	parent, ok, err := prior.Previous(ctx)
	if err != nil {
		return CandidateImpact{}, err
	}
	if !ok {
		return CandidateImpact{}, ErrInvalid
	}
	out := CandidateImpact{FromSnapshot: parent.SnapshotID(), Snapshot: prior.SnapshotID()}
	sampled := map[VerdictPair]int{}
	include := func(key string, old Verdict) bool {
		if old != Contradicts {
			return old == Supports
		}
		before, _ := parent.VerdictAt(key)
		return before != Contradicts
	}
	err = m.visitCandidate(ctx, prior, r, hypothesisID, include, func(c *Case, pair VerdictPair, _ GapField) error {
		counts := &out.PriorSupport
		if pair.Left == Contradicts {
			counts = &out.NewFailures
		}
		switch pair.Right {
		case Supports:
			counts.Supports++
		case Contradicts:
			counts.Contradicts++
		case Unknown:
			counts.Unknown++
		case Outside:
			counts.Outside++
		default:
			return ErrInvalid
		}
		if sampled[pair] < perPair {
			sampled[pair]++
			out.Samples = append(out.Samples, CounterexampleCase{Key: c.Key(), Verdicts: pair})
		}
		return nil
	})
	if err != nil {
		return CandidateImpact{}, err
	}
	return out, nil
}
