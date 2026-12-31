package semantic

import (
	"context"
	"maps"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

// A previously unaligned reference becomes observable when its domain key
// first appears, even if the reference payload itself never changed.
func (schema ContextSchema) changedRows(ctx context.Context, before, after *evidence.Snapshot, domain, source string) (map[string]bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(schema[domain]) == 0 {
		return nil, belief.ErrInvalid
	}
	if _, err := schema.Miner(); err != nil {
		return nil, err
	}
	delta, err := before.Diff(after)
	if err != nil {
		return nil, err
	}
	if _, ok := after.Sources()[domain]; !ok {
		return nil, belief.ErrInvalid
	}
	changed := map[string]bool{}
	for _, c := range delta.Changes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		updated := c.After.Source == source && c.After.PayloadHash != c.Before.PayloadHash
		joined := c.After.Source == domain && c.Before.Seq == 0
		if updated || joined {
			changed[c.After.Key] = true
		}
	}
	return changed, nil
}

func (schema ContextSchema) withTerms(source string, terms []TextTerm) ContextSchema {
	out := ContextSchema{}
	for name, defs := range schema {
		out[name] = maps.Clone(defs)
	}
	if len(terms) > 0 && out[source] == nil {
		out[source] = map[string]Feature{}
	}
	for _, t := range terms {
		out[source][t.Text] = t.Feature
	}
	return out
}
