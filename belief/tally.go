package belief

import "context"

// Retract the previous contribution before adding the replacement. Track
// source use as a multiset so an obsolete read cannot keep coverage open.
func (b *Belief) adjust(key string, t trial, delta int) {
	for _, source := range t.Sources {
		b.used[source] += delta
		if b.used[source] == 0 {
			delete(b.used, source)
		}
	}
	counts := &b.result.Discovery
	if ValidationKey(key) {
		counts = &b.result.Validation
	}
	switch t.Verdict {
	case Contradicts:
		counts.Contradicts += delta
	case Supports:
		counts.Supports += delta
	case Outside:
		counts.Outside += delta
	case Unknown:
		counts.Unknown += delta
		if b.rec.Hypothesis.Operator == implication {
			if delta > 0 {
				if b.unknown == nil {
					b.unknown = make(map[string]struct{})
				}
				b.unknown[key] = struct{}{}
			} else {
				delete(b.unknown, key)
			}
		}
	}
}

// A counterexample survives holes elsewhere. No amount of missing evidence
// proves a universal assertion. The two minimums are counts, not probabilities.
func (b *Belief) decide() {
	v := &b.result
	views := b.snapshot.Sources()
	v.Complete = views[b.rec.Hypothesis.Domain].Complete()
	if b.index != nil {
		v.Complete = v.Complete && b.index.exhaustive()
	}
	for source := range b.used {
		v.Complete = v.Complete && views[source].Complete()
	}
	policy := b.rec.Policy
	switch {
	case v.Discovery.Contradicts+v.Validation.Contradicts > 0:
		v.State = Refuted
	case v.Complete && v.Discovery.Unknown+v.Validation.Unknown == 0 && v.Discovery.Supports >= policy.MinDiscovery && v.Validation.Supports >= policy.MinValidation:
		v.State = Supported
	default:
		v.State = Inconclusive
	}
}

func (b *Belief) recount(ctx context.Context) error {
	views := b.snapshot.Sources()
	keys := views[b.rec.Hypothesis.Domain].Keys()
	if len(keys) != len(b.rec.Trials) {
		return ErrInvalid
	}
	b.used = map[string]int{}
	b.unknown = nil
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return err
		}
		t := b.rec.Trials[key]
		if t.Bucket != "" && (b.index == nil || !digest(t.Bucket)) {
			return ErrInvalid
		}
		if len(t.Sources) == 0 {
			return ErrInvalid
		}
		switch t.Verdict {
		case Supports, Contradicts, Outside, Unknown:
		default:
			return ErrInvalid
		}
		for i, name := range t.Sources {
			source, ok := views[name]
			if !ok || i > 0 && name <= t.Sources[i-1] {
				return ErrInvalid
			}
			if _, found := source.Lookup(key); !found && t.Verdict != Unknown {
				return ErrInvalid
			}
		}
		b.adjust(key, t, 1)
	}
	b.decide()
	return nil
}
