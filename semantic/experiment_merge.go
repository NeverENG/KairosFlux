package semantic

import (
	"context"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/branch"
	"github.com/ChronoBrew/KairosFlux/dependency"
)

// ExperimentReview retains verified judgments so each sample can be
// inspected with Explain. Base is nil for independently added questions.
type ExperimentReview struct {
	Base, Target, Source *belief.Belief
	Groups               []belief.AlternativeGroup
	base, target, source reviewedExperiment
}

// ReviewExperimentConflict obtains a fresh merge preview and explains one
// divergent experiment without resolving it. Both sides must have a live
// experiment for key. Supply the branch rules for historical checkout.
// Use PreviewWith on the same handles for an explicit choice.
func ReviewExperimentConflict(ctx context.Context, a branch.Store, target, source *branch.Branch, key string, samples int, rules ...dependency.Rule) (ExperimentReview, error) {
	if a == nil || target == nil || source == nil || target.Snapshot() == nil || source.Snapshot() == nil || samples < 0 {
		return ExperimentReview{}, belief.ErrInvalid
	}
	p, err := target.Preview(ctx, source, "review")
	if err != nil {
		return ExperimentReview{}, err
	}
	for _, c := range p.Conflicts {
		if c.Key != key || c.Premise != nil || c.Side != "" {
			continue
		}
		var result ExperimentReview
		result.target.experiment, result.Target, err = OpenExperiment(ctx, a, target, key)
		if err != nil {
			return ExperimentReview{}, err
		}
		result.source.experiment, result.Source, err = OpenExperiment(ctx, a, source, key)
		if err != nil {
			return ExperimentReview{}, err
		}
		if c.Base != nil && !c.Base.Delete {
			base, err := branch.Checkout(ctx, a, p.Base, rules...)
			if err != nil {
				return ExperimentReview{}, err
			}
			result.base.experiment, result.Base, err = OpenExperiment(ctx, a, base, key)
			if err != nil {
				return ExperimentReview{}, err
			}
			result.base = pinExperiment(base, key, result.base.experiment, result.Base)
		}
		result.target = pinExperiment(target, key, result.target.experiment, result.Target)
		result.source = pinExperiment(source, key, result.source.experiment, result.Source)
		result.Groups, err = belief.CompareAlternatives(ctx, result.Base, result.Target, result.Source, samples)
		if err != nil {
			return ExperimentReview{}, err
		}
		return result, nil
	}
	return ExperimentReview{}, belief.ErrInvalid
}

// Keep the interpretation paired with its original immutable revision even
// when the caller edits the exported comparison report.
type reviewedExperiment struct {
	experiment Experiment
	judgment   *belief.Belief
	head       *branch.Branch
	key        string
}

func pinExperiment(head *branch.Branch, key string, x Experiment, b *belief.Belief) reviewedExperiment {
	h, j := *head, *b
	return reviewedExperiment{experiment: x, judgment: &j, head: &h, key: key}
}

// PredicateTrace shows what the experiment looked for and what it found.
// A nil Observed means the predicate was reached but no value was available.
type PredicateTrace struct {
	Expected belief.Attribute
	Feature  Feature
	Observed *Observation
}

// InterpretationTrace includes only reached predicates. Then is nil when
// the antecedent was false or unknown. See Witness.Missing for absent rows.
type InterpretationTrace struct {
	Revision string
	Witness  belief.Witness
	If       PredicateTrace
	Then     *PredicateTrace
}

type ConflictTrace struct {
	Base           *InterpretationTrace
	Target, Source InterpretationTrace
}

// Explain traces a single case under the archived interpretations. Excerpts
// can contain source text. This does not consult the current source or head.
func (r ExperimentReview) Explain(key string) (ConflictTrace, error) {
	rows, err := r.ExplainCases(context.Background(), []string{key})
	if err != nil {
		return ConflictTrace{}, err
	}
	return rows[0], nil
}

// ExplainCases compiles each side once per batch. Results follow input
// order, including repeated keys. Cancellation or a missing case discards
// the whole batch. No mutable trace state is shared across callers.
func (r ExperimentReview) ExplainCases(ctx context.Context, keys []string) ([]ConflictTrace, error) {
	if len(keys) == 0 || r.target.judgment == nil || r.source.judgment == nil {
		return nil, belief.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := make([]ConflictTrace, len(keys))
	for side, s := range []reviewedExperiment{r.target, r.source, r.base} {
		if s.judgment == nil {
			continue
		}
		reader, err := s.experiment.Schema.newTraceReader()
		if err != nil {
			return nil, err
		}
		for i, key := range keys {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			detail, err := s.explain(reader, key)
			if err != nil {
				return nil, err
			}
			switch side {
			case 0:
				out[i].Target = detail
			case 1:
				out[i].Source = detail
			case 2:
				out[i].Base = &detail
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s reviewedExperiment) explain(reader traceReader, key string) (InterpretationTrace, error) {
	b, x := s.judgment, s.experiment
	if b == nil {
		return InterpretationTrace{}, belief.ErrInvalid
	}
	w, ok := b.Explain(key)
	if !ok {
		return InterpretationTrace{}, belief.ErrInvalid
	}
	observed, err := reader.read(b, key)
	if err != nil {
		return InterpretationTrace{}, err
	}
	trace := func(expected belief.Attribute, n int) PredicateTrace {
		t := PredicateTrace{Expected: expected, Feature: x.Schema[expected.Source][expected.Field]}
		if n < len(observed) {
			t.Observed = &observed[n]
		}
		return t
	}
	result := InterpretationTrace{Revision: b.ID(), Witness: w, If: trace(x.Rule.If, 0)}
	if result.If.Observed != nil && result.If.Observed.Value == x.Rule.If.Value {
		then := trace(x.Rule.Then, 1)
		result.Then = &then
	}
	return result, nil
}
