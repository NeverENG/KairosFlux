package semantic

import (
	"context"
	"maps"
	"slices"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

// Survey retains only the current snapshot and its token statistics.
// Use one sequential owner per investigation. Returned catalogs are detached.
type Survey struct {
	lazy        bool
	owner       evidence.Reader
	model       Model
	domain      string
	minDistinct int
	previous    *evidence.Snapshot
	groups      map[Family]*familyStats
	index       tokenIndex
}

func (m Model) Survey(domain string, minDistinct int) *Survey {
	return &Survey{model: m, domain: domain, minDistinct: minDistinct}
}

// Advance subtracts old contributions before adding new ones. A failed
// update drops the scratch counts and keeps the last accepted snapshot.
// The next call rebuilds counts and still reports the correct evidence delta.
func (s *Survey) Advance(ctx context.Context, next *evidence.Snapshot) (Catalog, evidence.Delta, error) {
	if err := ctx.Err(); err != nil {
		return Catalog{}, evidence.Delta{}, err
	}
	if next == nil || s.model.Decode == nil || !valid(s.model.Revision) || s.minDistinct < 2 {
		return Catalog{}, evidence.Delta{}, belief.ErrInvalid
	}
	sources := next.Sources()
	if _, ok := sources[s.domain]; !ok {
		return Catalog{}, evidence.Delta{}, belief.ErrInvalid
	}
	var delta evidence.Delta
	if s.previous != nil {
		var err error
		delta, err = s.previous.Diff(next)
		if err != nil {
			return Catalog{}, evidence.Delta{}, err
		}
	}
	groups, index := s.groups, s.index
	s.groups, s.index = nil, tokenIndex{}
	type termEdit struct {
		endpoint Endpoint
		token    string
	}
	var touched map[termEdit]struct{}
	var seeded map[string]bool
	update := func(snapshot *evidence.Snapshot, pin evidence.Ref, remove bool) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if pin.Seq == 0 || pin.Source == s.domain && belief.ValidationKey(pin.Key) {
			return nil
		}
		data, err := snapshot.Resolve(pin)
		if err != nil {
			return err
		}
		family, attrs, err := s.model.decode(pin.Source, pin.Key, data)
		if err != nil {
			return err
		}
		if touched != nil {
			for path, v := range attrs {
				if v.Token != "" {
					if seeded != nil && !seeded[v.Token] {
						if err := index.seed(ctx, groups, s.domain, v.Token); err != nil {
							return err
						}
						seeded[v.Token] = true
					}
					touched[termEdit{Endpoint{family, path}, v.Token}] = struct{}{}
				}
			}
		}
		g := groups[family]
		if remove {
			if g == nil || !g.remove(attrs) {
				return belief.ErrInvalid
			}
			if g.rows == 0 {
				delete(groups, family)
			}
		} else {
			if g == nil {
				g = &familyStats{columns: map[string]*column{}}
				groups[family] = g
			}
			g.add(attrs)
		}
		return nil
	}
	if groups == nil {
		groups = map[Family]*familyStats{}
		for _, name := range slices.Sorted(maps.Keys(sources)) {
			view := sources[name]
			for _, key := range view.Keys() {
				pin, _ := view.Lookup(key)
				if err := update(next, pin, false); err != nil {
					return Catalog{}, evidence.Delta{}, err
				}
			}
		}
		index = newTokenIndex()
		if err := index.populate(ctx, groups, s.domain, false); err != nil {
			return Catalog{}, evidence.Delta{}, err
		}
	} else {
		touched = map[termEdit]struct{}{}
		if s.lazy {
			seeded = map[string]bool{}
		}
		for _, change := range delta.Changes {
			if change.Before.PayloadHash == change.After.PayloadHash {
				continue
			}
			if err := update(s.previous, change.Before, true); err != nil {
				return Catalog{}, evidence.Delta{}, err
			}
			if err := update(next, change.After, false); err != nil {
				return Catalog{}, evidence.Delta{}, err
			}
		}
	}
	for change := range touched {
		if err := ctx.Err(); err != nil {
			return Catalog{}, evidence.Delta{}, err
		}
		e := change.endpoint
		n := 0
		if g := groups[e.Family]; g != nil {
			if c := g.columns[e.Path]; c != nil {
				n = c.counts[change.token]
			}
		}
		index.replace(s.domain, e, change.token, n)
	}
	out, err := summarize(ctx, next, s.domain, s.minDistinct, groups, index.scores)
	if err != nil {
		return Catalog{}, evidence.Delta{}, err
	}
	s.previous, s.groups, s.index = next, groups, index
	return out, delta, nil
}

func (f *familyStats) remove(attrs map[string]Scalar) bool {
	f.sealed = ""
	for path, v := range attrs {
		c := f.columns[path]
		if c == nil || c.field.Kinds[v.Kind] == 0 || v.Token != "" && c.counts[v.Token] == 0 {
			return false
		}
		c.field.Present--
		c.field.Kinds[v.Kind]--
		if c.field.Kinds[v.Kind] == 0 {
			delete(c.field.Kinds, v.Kind)
		}
		if v.Token != "" {
			c.field.Usable--
			c.setCount(v.Token, c.counts[v.Token]-1)
		}
		if c.field.Present == 0 {
			delete(f.columns, path)
		}
	}
	f.rows--
	return true
}
