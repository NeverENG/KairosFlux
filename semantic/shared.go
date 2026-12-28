package semantic

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/internal/pagepool"
)

// SharedInvestigation is a private execution scope for one immutable ontology
// and one authorized provider set. Replace it on a cut or authority change.
// Only verified alignments are retained. Questions and reports stay private.
type SharedInvestigation struct {
	base      Ontology
	providers []Provider
	pages     pagepool.Handle
	paths     map[slot]*route
}

type route struct {
	id   string
	cost atomic.Int64
}

// Share reserves a separate estimated byte budget for verified paths.
// Its lifetime is controlled by the caller, never by a global registry.
func (o Ontology) Share(bytes int64, providers ...Provider) (*SharedInvestigation, error) {
	if o.base == nil || bytes <= 0 {
		return nil, belief.ErrInvalid
	}
	s := &SharedInvestigation{base: o, providers: slices.Clone(providers), pages: pagepool.Handle{Pool: pagepool.New(bytes)}, paths: make(map[slot]*route)}
	for n, p := range s.providers {
		if p.Ask == nil || !o.accepts(p.Capability) {
			return nil, ErrCutMismatch
		}
		k := slot{p.Predicate(), p.Domain}
		if s.paths[k] != nil {
			return nil, ErrRedundant
		}
		s.paths[k] = &route{id: strconv.Itoa(n)}
	}
	return s, nil
}

func (s *SharedInvestigation) Plan(ctx context.Context, q Question) (Investigation, error) {
	return s.base.plan(ctx, q, s, s.providers...)
}

const proofKind = "verified"

// Only the agent actually invoking Ask spends a call. A follower can
// still use its remaining budget to challenge another independent path.
func (i Investigation) resolve(ctx context.Context, p Provider) (observation, bool, error) {
	load := func() (observation, error) {
		study, err := p.Ask(ctx, p.Inquiry)
		if err != nil {
			return observation{}, err
		}
		return i.before.verify(ctx, p.Capability, study)
	}
	s := i.shared
	if s == nil {
		e, err := load()
		return e, true, err
	}
	r := s.paths[slot{p.Predicate(), p.Domain}]
	sent := false
	compute := func() (any, int64, error) {
		sent = true
		start := time.Now()
		e, err := load()
		if ctx.Err() != nil {
			return nil, 0, ctx.Err()
		}
		if err != nil {
			// Retry failed routes after available alternatives, never cache errors.
			r.cost.Store(1 << 62)
			return nil, 0, err
		}
		r.cost.Store(int64(time.Since(start)))
		a := e.path
		weight := int64(2048) + int64(len(a.byLeft)+len(a.byRight))*768 + int64(len(a.collisions))*1024
		return e, weight, nil
	}
	v, err := s.pages.Get(ctx, proofKind, r.id, compute)
	// A canceled leader must not poison another agent's active inquiry.
	if !sent && ctx.Err() == nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		v, err = s.pages.Get(ctx, proofKind, r.id, compute)
	}
	if err != nil {
		return observation{}, sent, err
	}
	return v.(observation), sent, nil
}
