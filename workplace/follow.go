package workplace

import (
	"context"
	"slices"

	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

// Plan discovers structure from a domain and optional reference sources.
// Limit is a per-source bound, never a sample size.
type Plan struct {
	Scope              evidence.Scope
	Domain             string
	References         []string
	Limit, MinDistinct int
	Rules              []dependency.Rule
}

type Update struct {
	Snapshot     *evidence.Snapshot
	Delta        evidence.Delta
	Catalog      semantic.Catalog
	Graph        *dependency.Graph
	Dependencies dependency.Report
}

// Follow publishes a complete snapshot, catalog and rule graph together.
// Initial discovery builds every rule. Later passes refresh actual reads.
// The callback owns publication policy. Notifications may coalesce.
func (i Index) Follow(ctx context.Context, w *Workplace, p Plan, accept func(context.Context, Update) error) error {
	if accept == nil || p.MinDistinct < 2 || p.Limit < 1 {
		return ErrInvalid
	}
	subs := make([]semantic.Subscription, 0, len(p.References)+1)
	for _, name := range append([]string{p.Domain}, p.References...) {
		s, err := i.Bind(w, name)
		if err != nil {
			return err
		}
		sub, err := s.SubscribeAll(p.Limit)
		if err != nil {
			return err
		}
		subs = append(subs, sub)
	}
	rules := slices.Clone(p.Rules)
	var previous *evidence.Snapshot
	var graph *dependency.Graph
	return semantic.Observe(ctx, subs, func(ctx context.Context, rows []evidence.Source) error {
		var u Update
		var err error
		if previous == nil {
			u.Snapshot, err = w.Capture(ctx, p.Scope, rows...)
		} else {
			u.Snapshot, err = previous.Advance(ctx, w.Archive(), rows...)
			if err == nil {
				u.Delta, err = previous.Diff(u.Snapshot)
			}
		}
		if err != nil {
			return err
		}
		u.Catalog, err = i.model.Discover(ctx, u.Snapshot, p.Domain, p.MinDistinct)
		if err != nil {
			return err
		}
		projection, err := u.Catalog.Projection()
		if err != nil {
			return err
		}
		in := dependency.Input{Snapshot: u.Snapshot, Projections: []dependency.Projection{projection}}
		if graph == nil {
			u.Graph, err = dependency.Build(ctx, in, rules...)
			u.Dependencies.After = u.Snapshot.ID()
		} else {
			u.Graph, u.Dependencies, err = graph.Refresh(ctx, in)
		}
		if err != nil {
			return err
		}
		if err := accept(ctx, u); err != nil {
			return err
		}
		previous, graph = u.Snapshot, u.Graph
		return nil
	})
}
