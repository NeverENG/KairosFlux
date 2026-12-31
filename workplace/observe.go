package workplace

import (
	"context"
	"slices"

	"github.com/ChronoBrew/KairosFlux/evolution"
)

// ObserveCatalog watches committed heads without evaluating rules. It loads
// the latest head on startup, waiting for the first publication if necessary.
// Each delivered generation is newer than the last.
// Rapid publications may coalesce. Use OpenCatalogGeneration to fill gaps.
func (i Index) ObserveCatalog(ctx context.Context, w *Workplace, p Plan, accept func(context.Context, Update) error) error {
	if accept == nil {
		return ErrInvalid
	}
	j, err := i.journal(w, p)
	if err != nil {
		return err
	}
	rules := slices.Clone(p.Rules)
	// A notification can arrive during the initial read or a previous restore.
	// Check the durable generation before reconstructing the evidence graph.
	load := func(ctx context.Context) (Update, error) {
		defer j.protect()()
		last := j.generation
		h, err := j.head(ctx)
		if err == ErrNotFound && last == 0 {
			return Update{}, nil
		}
		if err != nil {
			return Update{}, err
		}
		if j.generation < last {
			return Update{}, ErrCorrupt
		}
		if j.generation == last {
			return Update{}, nil
		}
		_, u, err := j.resume(ctx, i.model, rules, h)
		return u, err
	}
	return evolution.Observe(ctx, []evolution.Key{{Store: j.store, Name: j.key}}, func(ctx context.Context, _ int) error {
		u, err := load(ctx)
		if err != nil || u.Generation == 0 {
			return err
		}
		// Consumers may publish new facts or trigger maintenance.
		return accept(ctx, u)
	})
}
