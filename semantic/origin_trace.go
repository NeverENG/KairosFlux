package semantic

import (
	"context"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

// Retain only the winning comparison, independently of editable reports.
type originReview struct {
	prior    string
	examples DisagreementExamples
	review   ExperimentReview
}

// OriginTrace compares current judgments with observations under the same
// schema on an earlier snapshot. No judgment on that snapshot is implied.
// Missing means confirmed absence. Unconfirmed means incomplete coverage.
// Only aligned rows reach the trigger. Only a true trigger reaches outcomes.
type OriginTrace struct {
	Key, PriorSnapshot                         string
	PriorPins                                  []evidence.Ref
	Missing, Unconfirmed                       []string
	PriorTrigger, PriorLeader, PriorChallenger *Observation
	Current                                    ConflictTrace
}

// ExplainOrigins opens the prior cut once for all discovery examples of a
// successful Since exploration. It does not read branch heads or write any
// judgments. Results follow the original OriginExamples.Keys order.
func (c Competition) ExplainOrigins(ctx context.Context, a evidence.Reader) ([]OriginTrace, error) {
	p := c.origins
	if p == nil || a == nil {
		return nil, belief.ErrInvalid
	}
	prior, err := evidence.Open(ctx, a, p.prior)
	if err != nil {
		return nil, err
	}
	return p.explainOn(ctx, prior)
}

func (p *originReview) explainOn(ctx context.Context, prior *evidence.Snapshot) ([]OriginTrace, error) {
	keys := p.examples.Keys()
	current, err := p.review.ExplainCases(ctx, keys)
	if err != nil {
		return nil, err
	}
	// The competition froze one schema for both interpretations.
	x, y := p.review.target.experiment, p.review.source.experiment
	reader, err := x.Schema.newTraceReader()
	if err != nil {
		return nil, err
	}
	get := func(attr belief.Attribute) *Observation {
		sample := reader.samples[[2]string{attr.Source, attr.Field}]
		if sample == nil {
			return nil
		}
		o := sample()
		return &o
	}
	views := prior.Sources()
	out := make([]OriginTrace, len(keys))
	for i, key := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		t := &out[i]
		t.Key, t.PriorSnapshot, t.Current = key, p.prior, current[i]
		for _, name := range []string{x.Rule.If.Source, x.Rule.Then.Source} {
			view := views[name]
			if pin, ok := view.Lookup(key); ok {
				t.PriorPins = append(t.PriorPins, pin)
			} else if view.Complete() {
				t.Missing = append(t.Missing, name)
			} else {
				t.Unconfirmed = append(t.Unconfirmed, name)
			}
		}
		if len(t.PriorPins) != 2 {
			continue
		}
		clear(reader.samples)
		for _, pin := range t.PriorPins {
			raw, err := prior.Resolve(pin)
			if err != nil {
				return nil, err
			}
			if _, err = reader.miner.Decode(pin.Source, raw); err != nil {
				return nil, err
			}
			if pin.Source == x.Rule.If.Source {
				t.PriorTrigger = get(x.Rule.If)
				if t.PriorTrigger == nil || t.PriorTrigger.Value != x.Rule.If.Value {
					break
				}
			} else {
				t.PriorLeader = get(x.Rule.Then)
				t.PriorChallenger = get(y.Rule.Then)
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
