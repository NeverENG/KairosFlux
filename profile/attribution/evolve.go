package attribution

import (
	"context"

	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/evolution"
	"github.com/ChronoBrew/KairosFlux/profile"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

// Plan binds trusted local code and event streams to one saved initial tracker.
// Seed is only used when the journal has no publications. Use a new feed name
// when changing subscription contracts. Committed is optional instrumentation.
type Plan struct {
	Seed     string
	Bindings Bindings
	Rules    []dependency.Rule
	Inputs   []evolution.Input
	// Discovery selects current membership instead of replaying explicit Inputs.
	Discovery *semantic.Discovery
	Committed func(sequence uint64, report Report)
}

// Evolve serializes evidence, profile and dependency transitions. The feed
// CAS publishes the checkpoint and its source cursors together. A failed
// publication leaves the last accepted snapshot authoritative on restart.
func (f Feed) Evolve(ctx context.Context, p Plan) error {
	if p.Discovery != nil && len(p.Inputs) != 0 {
		return profile.ErrInvalidInput
	}
	seq, id, err := f.Head(ctx)
	if err != nil {
		return err
	}
	if seq == 0 {
		id = p.Seed
	}
	archive := evidence.Archive(f.Store)
	if p.Bindings.Events != nil {
		var ok bool
		archive, ok = p.Bindings.Events.(evidence.Archive)
		if !ok {
			return profile.ErrInvalidInput
		}
	}
	current, err := Restore(ctx, f.Store, id, p.Bindings, p.Rules...)
	if err != nil {
		return err
	}
	publish := func(ctx context.Context, ontology semantic.Ontology, events *evidence.Snapshot) error {
		var next *Tracker
		var report Report
		var err error
		if r := p.Bindings.Roster; r != nil && current.ontology.SnapshotID() != ontology.SnapshotID() {
			next, report, err = current.grow(ctx, *r, ontology, events)
		} else {
			next, report, err = current.Refresh(ctx, ontology, events)
		}
		if err != nil {
			return err
		}
		if seq != 0 && next == current {
			return nil
		}
		ok, err := f.Publish(ctx, seq, next)
		if err != nil {
			return err
		}
		if !ok {
			return ErrFeed
		}
		current = next
		seq++
		if p.Committed != nil {
			p.Committed(seq, report)
		}
		return nil
	}
	snapshot := current.index.Snapshot()
	if p.Discovery != nil {
		d := *p.Discovery
		if len(d.Endpoints) > 0 {
			d.EndpointArchive = f.Store
			if p.Bindings.Base != nil {
				var ok bool
				d.EndpointArchive, ok = p.Bindings.Base.(evidence.Archive)
				if !ok {
					return profile.ErrInvalidInput
				}
			}
		}
		return d.Follow(ctx, current.Ontology(), snapshot, archive, p.Bindings.Studies, publish)
	}
	return evolution.Follow(ctx, snapshot, archive, p.Inputs, func(ctx context.Context, events *evidence.Snapshot) error {
		return publish(ctx, current.Ontology(), events)
	})
}

// ObserveHead coalesces wakeups, including a startup catch-up. Consumers
// still retrieve every transition from their own durable cursor.
func (f Feed) ObserveHead(ctx context.Context, visit func(context.Context, uint64, string) error) error {
	store, ok := f.Store.(evolution.Source)
	if !ok || visit == nil || f.Name == "" {
		return profile.ErrInvalidInput
	}
	var sent uint64
	return evolution.Observe(ctx, []evolution.Key{{Store: store, Name: f.key()}}, func(ctx context.Context, _ int) error {
		n, id, err := f.Head(ctx)
		if err != nil || n == sent {
			return err
		}
		if n < sent {
			return ErrFeed
		}
		if err = visit(ctx, n, id); err != nil {
			return err
		}
		sent = n
		return nil
	})
}
