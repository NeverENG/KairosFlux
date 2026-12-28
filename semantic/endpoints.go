package semantic

import (
	"context"

	"github.com/ChronoBrew/KairosFlux/evidence"
)

// Endpoint growth is append-only. A recycled account must never inherit a
// previous version's events. A new dictionary invalidates every study,
// including studies not directly connected to the new member.
func (o Ontology) extend(ctx context.Context, archive evidence.Archive, rows []evidence.Source, authorities []Authority) (Ontology, error) {
	if len(rows) == 0 {
		return o, nil
	}
	views := o.base.Sources()
	additions := map[string]evidence.Source{}
	for _, row := range rows {
		view := views[row.Name]
		if !view.Complete() {
			return o, ErrCutMismatch
		}
		retained := 0
		for _, pin := range row.Refs {
			if err := ctx.Err(); err != nil {
				return o, err
			}
			if old, ok := view.Lookup(pin.Key); ok {
				if old != pin {
					return o, ErrCutMismatch
				}
				retained++
			}
		}
		if retained != len(view.Keys()) {
			return o, ErrCutMismatch
		}
		if len(row.Refs) > retained {
			row.Complete = true
			additions[row.Name] = row
		}
	}
	if len(additions) == 0 {
		return o, nil
	}
	// Never silently drop an obligation when recompiling from a new base.
	covered := map[slot]bool{}
	for _, a := range authorities {
		covered[slot{a.Role, a.Family.Source()}] = true
	}
	for key := range o.entries {
		if !covered[key] {
			return o, ErrCutMismatch
		}
	}
	cuts := o.base.Cuts()
	sources := make([]evidence.Source, len(cuts))
	for i, cut := range cuts {
		if src, ok := additions[cut.Name]; ok {
			sources[i] = src
		} else {
			sources[i].Cut = cut
		}
	}
	base, err := o.base.Advance(ctx, archive, sources...)
	if err != nil {
		return o, err
	}
	return o.model.Ontology(base)
}
