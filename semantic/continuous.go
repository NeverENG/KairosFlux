package semantic

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/evolution"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

// Authority declares one entire key family as the authorized bridge domain
// for this role and scope. Field/value-filtered subsets cannot be authorities.
type Authority struct {
	Family      Subscription
	Role        Predicate
	MinDistinct int
	Policy      belief.Policy
	Budget      int
	// PerBinding permits independent, uncontested pairs even when a different
	// endpoint collides. Default false requires a globally one-to-one path.
	PerBinding bool
}

// Discovery follows current membership. All inputs are sampled before the
// initial presentation, so bootstrap never exposes an unverified seed.
type Discovery struct {
	// Endpoints are opt-in complete, append-only family dictionaries.
	Endpoints       []Subscription
	EndpointArchive evidence.Archive
	Events          []Subscription
	// History discovers keys by stable KV family and consumes every version.
	// The event decoder must handle non-matching states such as cancellations.
	History     []Subscription
	Authorities []Authority
}

// Follow presents the event and identity views together. Each domain has a
// separate archive of immutable studies. Endpoint growth requires every active authority.
func (d Discovery) Follow(ctx context.Context, initial Ontology, events *evidence.Snapshot, archive evidence.Archive, studies map[string]evidence.Archive, accept func(context.Context, Ontology, *evidence.Snapshot) error) error {
	if initial.base == nil || events == nil || events.Scope() != initial.Scope() || archive == nil || accept == nil {
		return evidence.ErrInvalid
	}
	subs := slices.Clone(d.Events)
	for _, s := range d.History {
		if _, ok := s.db.(evolution.Source); !ok || !s.familyOnly || s.watch.index.model.Revision != KV().Revision {
			return belief.ErrInvalid
		}
		subs = append(subs, s)
	}
	eventEnd := len(subs)
	views := events.Sources()
	for _, s := range subs {
		v, ok := views[s.Source()]
		if !ok || v.Complete() {
			return ErrCutMismatch
		}
	}
	authorities := slices.Clone(d.Authorities)
	for _, a := range authorities {
		domain := a.Family.Source()
		if !a.Family.familyOnly || studies[domain] == nil || a.Family.watch.index.model.Revision != initial.model.Revision ||
			a.MinDistinct < 2 || a.Budget < 1 || a.Policy.MinDiscovery < 1 || a.Policy.MinValidation < 1 {
			return belief.ErrInvalid
		}
		if _, exists := initial.base.Sources()[domain]; exists {
			return ErrCutMismatch
		}
		subs = append(subs, a.Family)
	}
	endpointStart := len(subs)
	if len(d.Endpoints) > 0 && d.EndpointArchive == nil {
		return evidence.ErrInvalid
	}
	for _, s := range d.Endpoints {
		if !s.familyOnly || s.watch.index.model.Revision != initial.model.Revision {
			return ErrCutMismatch
		}
		subs = append(subs, s)
	}
	current := initial
	return Observe(ctx, subs, func(ctx context.Context, rows []evidence.Source) error {
		next, err := current.extend(ctx, d.EndpointArchive, rows[endpointStart:], authorities)
		if err != nil {
			return err
		}
		for i, a := range authorities {
			src := rows[eventEnd+i]
			var err error
			next, err = next.reinvestigate(ctx, a, src, studies[src.Name])
			if err != nil {
				return err
			}
		}
		snapshot, err := replaceSelections(ctx, events, archive, rows[:len(d.Events)])
		if err != nil {
			return err
		}
		advanced := false
		for i, source := range rows[len(d.Events):eventEnd] {
			view := snapshot.Sources()[source.Name]
			// A disappearing key is not evidence of a business cancellation.
			retained := 0
			for _, head := range source.Refs {
				if old, ok := view.Lookup(head.Key); ok {
					if head.Seq < old.Seq || head.Seq == old.Seq && head != old {
						return evidence.ErrEvidence
					}
					retained++
				}
			}
			if retained != len(view.Keys()) {
				return evidence.ErrEvidence
			}
			store := subs[len(d.Events)+i].db.(evolution.Source)
			for _, head := range source.Refs {
				if old, ok := view.Lookup(head.Key); ok && old == head {
					continue
				}
				in := evolution.Input{Source: source.Name, Key: head.Key, Store: store}
				err := evolution.CatchUp(ctx, snapshot, archive, in, head, func(ctx context.Context, updated *evidence.Snapshot) error {
					if err := accept(ctx, next, updated); err != nil {
						return err
					}
					snapshot = updated
					advanced = true
					return nil
				})
				if err != nil {
					return err
				}
			}
		}
		if !advanced {
			if err := accept(ctx, next, snapshot); err != nil {
				return err
			}
		}
		events, current = snapshot, next
		return nil
	})
}

func replaceSelections(ctx context.Context, events *evidence.Snapshot, archive evidence.Archive, rows []evidence.Source) (*evidence.Snapshot, error) {
	if len(rows) == 0 {
		return events, nil
	}
	views := events.Sources()
	changed := map[string]evidence.Source{}
	for _, row := range rows {
		if views[row.Name].Position() != row.Position {
			changed[row.Name] = row
		}
	}
	if len(changed) == 0 {
		return events, nil
	}
	cuts := events.Cuts()
	all := make([]evidence.Source, len(cuts))
	for i, cut := range cuts {
		if row, ok := changed[cut.Name]; ok {
			all[i] = row
		} else {
			all[i].Cut = cut
		}
	}
	return events.Advance(ctx, archive, all...)
}

func (o Ontology) reinvestigate(ctx context.Context, a Authority, source evidence.Source, archive evidence.Archive) (Ontology, error) {
	p := a.Role
	k := slot{p, source.Name}
	// A verification budget or policy change must invalidate reuse too.
	data, err := json.Marshal(struct {
		Selection           string
		MinDistinct, Budget int
		Policy              belief.Policy
		PerBinding          bool
	}{source.Position, a.MinDistinct, a.Budget, a.Policy, a.PerBinding})
	if err != nil {
		return o, err
	}
	source.Position = "family/" + temporal.HashPayload(data)
	var contract string
	if a.PerBinding {
		// Stable across unrelated bridge revisions, but not across changes in
		// endpoint dictionaries, model, selection, policy or verification budget.
		raw, err := json.Marshal(struct {
			Base, Query         string
			MinDistinct, Budget int
			Policy              belief.Policy
		}{o.SnapshotID(), a.Family.query, a.MinDistinct, a.Budget, a.Policy})
		if err != nil {
			return o, err
		}
		contract = temporal.HashPayload(raw)
	}
	if prev, ok := o.entries[k]; ok && prev.cap.Position == source.Position && prev.contract == contract {
		return o, nil
	}

	// Only the explicitly declared, unfiltered family covers this domain.
	// The same subscription remains partial for ordinary profile queries.
	source.Complete = true
	bridge, err := evidence.Capture(ctx, archive, o.Scope(), source)
	if err != nil {
		return o, err
	}
	joined, err := evidence.Join(ctx, archive, o.base, bridge)
	if err != nil {
		return o, err
	}
	study, err := o.model.Investigate(ctx, archive, joined, source.Name, a.MinDistinct, a.Policy, a.Budget)
	if err != nil {
		return o, err
	}
	id, err := study.Save(ctx)
	if err != nil {
		return o, err
	}
	c := Capability{Inquiry: Inquiry{Left: p.Left, Right: p.Right, Scope: o.Scope(), Revision: o.model.Revision, Domain: source.Name, Position: source.Position}, Role: p.Role, StudyID: id}
	revised, err := o.observe(ctx, c, study)
	if errors.Is(err, ErrUnverified) || errors.Is(err, ErrAmbiguous) || errors.Is(err, ErrRepeated) {
		// Preserve the obligation even when no path survives. Dropping a
		// dissenting source could silently promote the remaining observations.
		o.entries = maps.Clone(o.entries)
		o.entries[k] = observation{cap: c, perBinding: a.PerBinding, contract: contract}
		return o, nil
	}
	if err != nil {
		return o, err
	}
	row := revised.entries[k]
	row.perBinding = a.PerBinding
	row.contract = contract
	revised.entries[k] = row
	return revised, nil
}
