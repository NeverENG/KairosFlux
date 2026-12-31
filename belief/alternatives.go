package belief

import "context"

// AlternativeGroup counts a single pattern of verdicts, including cases
// where both alternatives agree but differ from their common interpretation.
// Base is empty only when the question did not exist at the merge base.
type AlternativeGroup struct {
	Base              Verdict
	Target, Source    Verdict
	Count, Validation int
	Samples           []string
}

// CompareAlternatives compares judgments over one frozen population. Groups
// and samples follow first occurrence in key order. The sample budget is per
// group so a rare counterexample cannot be hidden by a large agreement group.
func CompareAlternatives(ctx context.Context, base, target, source *Belief, samples int) ([]AlternativeGroup, error) {
	if samples < 0 || target == nil || source == nil || target.ID() == "" || source.ID() == "" {
		return nil, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	domain := target.rec.Hypothesis.Domain
	for _, other := range []*Belief{source, base} {
		if other != nil && (other.SnapshotID() != target.SnapshotID() || other.rec.Hypothesis.Domain != domain) {
			return nil, ErrInvalid
		}
	}
	var groups []AlternativeGroup
	index := map[[3]Verdict]int{}
	for _, key := range target.snapshot.Sources()[domain].Keys() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		pattern := [3]Verdict{"", target.rec.Trials[key].Verdict, source.rec.Trials[key].Verdict}
		if base != nil {
			pattern[0] = base.rec.Trials[key].Verdict
		}
		i, found := index[pattern]
		if !found {
			i = len(groups)
			index[pattern] = i
			groups = append(groups, AlternativeGroup{Base: pattern[0], Target: pattern[1], Source: pattern[2]})
		}
		g := &groups[i]
		g.Count++
		if ValidationKey(key) {
			g.Validation++
		}
		if len(g.Samples) < samples {
			g.Samples = append(g.Samples, key)
		}
	}
	return groups, nil
}
