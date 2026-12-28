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
	// CatalogName opts into durable publication and automatic catch-up.
	CatalogName        string
	Scope              evidence.Scope
	Domain             string
	References         []string
	Limit, MinDistinct int
	Rules              []dependency.Rule
}

type Update struct {
	// Generation is zero for ephemeral plans.
	Generation   uint64
	Snapshot     *evidence.Snapshot
	Delta        evidence.Delta
	Catalog      semantic.Catalog
	Graph        *dependency.Graph
	Dependencies dependency.Report
}

// Follow publishes a complete snapshot, catalog and rule graph together.
// Initial discovery builds every rule. Later passes refresh actual reads.
// Named catalogs commit before accept. A callback failure does not roll
// back the head. A new observer receives the latest generation at startup.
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
	survey := i.model.Survey(p.Domain, p.MinDistinct)
	var current Update
	var j *journal

	if p.CatalogName != "" {
		var err error
		j, err = i.journal(w, p)
		if err != nil {
			return err
		}
		saved, u, err := j.restore(ctx, i.model, rules)
		if err != nil && err != ErrNotFound {
			return err
		}
		if err == nil {
			survey, current = saved, u
		}
	}
	return semantic.Observe(ctx, subs, func(ctx context.Context, rows []evidence.Source) error {
		if current.Generation != 0 && sameSelection(current.Snapshot, rows) {
			saved := current
			current = Update{Snapshot: saved.Snapshot, Graph: saved.Graph}
			return accept(ctx, saved)
		}
		var u Update
		var err error
		if current.Snapshot == nil {
			u.Snapshot, err = w.Capture(ctx, p.Scope, rows...)
		} else {
			u.Snapshot, err = current.Snapshot.Advance(ctx, w.Archive(), rows...)
		}
		if err != nil {
			return err
		}
		u.Catalog, u.Delta, err = survey.Advance(ctx, u.Snapshot)
		if err != nil {
			return err
		}
		if j != nil {
			// SubscribeAll covers every live version in an append-only source.
			// A missing or older head signals lost data, never a business deletion.
			for _, change := range u.Delta.Changes {
				if change.Before.Seq > change.After.Seq {
					return evidence.ErrEvidence
				}
			}
		}
		projection, err := u.Catalog.Projection()
		if err != nil {
			return err
		}
		in := dependency.Input{Snapshot: u.Snapshot, Projections: []dependency.Projection{projection}}
		if current.Graph == nil {
			u.Graph, err = dependency.Build(ctx, in, rules...)
			u.Dependencies.After = u.Snapshot.ID()
		} else {
			u.Graph, u.Dependencies, err = current.Graph.Refresh(ctx, in)
		}
		if err != nil {
			return err
		}
		if j != nil {
			if err := j.publish(ctx, survey, &u); err != nil {
				return err
			}
		}
		if err := accept(ctx, u); err != nil {
			return err
		}
		current = Update{Snapshot: u.Snapshot, Graph: u.Graph}
		return nil
	})
}

// Observe positions bind the selection contract and all pins. Comparing
// them at startup avoids republishing an unchanged recovered generation.
func sameSelection(s *evidence.Snapshot, rows []evidence.Source) bool {
	views := s.Sources()
	if len(views) != len(rows) {
		return false
	}
	for _, row := range rows {
		if views[row.Name].Position() != row.Position {
			return false
		}
	}
	return true
}
