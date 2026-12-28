package semantic

import (
	"context"
	"encoding/json"
	"slices"

	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/evolution"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

// LiveReader combines indexed reads with commit hints from the same database.
type LiveReader interface {
	TrackingReader
	evolution.PublicationSource
}

// Subscription binds one logical source to a bounded semantic query. The
// filter is compiled at construction, so callers may reuse its maps.
type Subscription struct {
	watch      *Watch
	db         LiveReader
	query      string
	limit      int
	familyOnly bool
}

func (i Index) Subscribe(db LiveReader, f Filter, maxRows int) (Subscription, error) {
	if maxRows < 1 {
		return Subscription{}, ErrRowLimit
	}
	w, err := i.Watch(db, f)
	if err != nil {
		return Subscription{}, err
	}
	terms, _ := f.terms()
	contract := term(append([]string{i.revision}, terms...)...)
	return Subscription{
		watch: w, db: db, limit: maxRows,
		query:      temporal.HashPayload([]byte(contract)),
		familyOnly: f.Template != "" && len(f.Equal) == 0 && len(f.Contains) == 0,
	}, nil
}

func (s Subscription) Source() string {
	if s.watch == nil {
		return ""
	}
	return s.watch.index.source
}

// Observe delivers exact current membership, including rows that leave a
// selection. Signals may coalesce. Use evolution.Follow for per-key history.
// On startup all sources are read before the first callback. Positions are
// content-derived so reopening a query does not manufacture a revision.
func Observe(ctx context.Context, subscriptions []Subscription, accept func(context.Context, []evidence.Source) error) error {
	if accept == nil {
		return evidence.ErrInvalid
	}
	subscriptions = slices.Clone(subscriptions)
	inputs := make([]evolution.PublicationSource, len(subscriptions))
	names := map[string]bool{}
	for i, s := range subscriptions {
		if s.watch == nil || names[s.Source()] {
			return evidence.ErrInvalid
		}
		names[s.Source()] = true
		inputs[i] = s.db
	}
	views := make([]evidence.Source, len(inputs))
	stamps := make([]WatchStamp, len(inputs))
	initialized := false
	return evolution.ObservePublications(ctx, inputs, func(ctx context.Context, dirty int) error {
		changed := false
		for i, s := range subscriptions {
			if initialized && i != dirty {
				continue
			}
			cut, stamp, _, err := s.watch.ReadSince(ctx, s.query, s.limit, stamps[i])
			if err != nil {
				return err
			}
			if stamp.Same(stamps[i]) {
				continue
			}
			stamps[i] = stamp
			if initialized && slices.Equal(views[i].Refs, cut.Refs) {
				continue
			}
			data, err := json.Marshal(cut.Cut)
			if err != nil {
				return err
			}
			cut.Position = temporal.HashPayload(data)
			views[i] = cut
			changed = true
		}
		initialized = true
		if !changed {
			return nil
		}
		own := slices.Clone(views)
		for i := range own {
			own[i].Refs = slices.Clone(own[i].Refs)
		}
		return accept(ctx, own)
	})
}
