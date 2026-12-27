package semantic

import (
	"cmp"
	"context"
	"maps"
	"slices"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

// Relation claims each member of From.Family has exactly one target.
// It says nothing about how many members may reference the same target.
type Relation struct{ From, To Endpoint }

type Candidate struct {
	Relation Relation
	// Hits count rows, Distinct counts independent matching values.
	Hits, Distinct, Misses, Collisions, Unknown int
}

type Catalog struct {
	Domain      string
	MinDistinct int
	Snapshot    string
	Entities    []Entity
	Candidates  []Candidate
}

type column struct {
	field  Field
	counts map[string]int
}
type familyStats struct {
	rows    int
	columns map[string]*column
}

func (f *familyStats) add(attrs map[string]Scalar) {
	f.rows++
	for path, v := range attrs {
		c := f.columns[path]
		if c == nil {
			c = &column{field: Field{Path: path, Kinds: map[string]int{}}, counts: map[string]int{}}
			f.columns[path] = c
		}
		c.field.Present++
		c.field.Kinds[v.Kind]++
		if v.Token != "" {
			c.field.Usable++
			c.counts[v.Token]++
		}
	}
}

// Discover treats the selected domain as query rows and other sources as
// reference dictionaries. Held-out query payloads do not reach Decode.
func (m Model) Discover(ctx context.Context, s *evidence.Snapshot, domain string, minDistinct int) (Catalog, error) {
	if s == nil || m.Decode == nil || !valid(m.Revision) || minDistinct < 2 {
		return Catalog{}, belief.ErrInvalid
	}
	sources := s.Sources()
	if _, ok := sources[domain]; !ok {
		return Catalog{}, belief.ErrInvalid
	}
	groups := map[Family]*familyStats{}
	for _, source := range slices.Sorted(maps.Keys(sources)) {
		view := sources[source]
		for _, key := range view.Keys() {
			if err := ctx.Err(); err != nil {
				return Catalog{}, err
			}
			if source == domain && belief.ValidationKey(key) {
				continue
			}
			pin, _ := view.Lookup(key)
			data, err := s.Resolve(pin)
			if err != nil {
				return Catalog{}, err
			}
			family, attrs, err := m.decode(source, key, data)
			if err != nil {
				return Catalog{}, err
			}
			if groups[family] == nil {
				groups[family] = &familyStats{columns: map[string]*column{}}
			}
			groups[family].add(attrs)
		}
	}
	out := Catalog{Snapshot: s.ID(), Domain: domain, MinDistinct: minDistinct}
	// Invert distinct target values once. No Cartesian product of source rows.
	type bucket struct {
		endpoint Endpoint
		count    int
	}
	targets := map[string][]bucket{}
	families := slices.SortedFunc(maps.Keys(groups), compareFamily)
	for _, family := range families {
		g := groups[family]
		e := Entity{Family: family, Rows: g.rows}
		for _, path := range slices.Sorted(maps.Keys(g.columns)) {
			c := g.columns[path]
			field := c.field
			field.Distinct = len(c.counts)
			field.Identifier = field.Distinct >= minDistinct && field.Distinct == g.rows
			e.Fields = append(e.Fields, field)
			if family.Source == domain || field.Distinct < minDistinct {
				continue
			}
			for token, n := range c.counts {
				targets[token] = append(targets[token], bucket{Endpoint{family, path}, n})
			}
		}
		out.Entities = append(out.Entities, e)
	}
	for _, family := range families {
		if family.Source != domain {
			continue
		}
		g := groups[family]
		for path, c := range g.columns {
			if len(c.counts) < minDistinct {
				continue
			}
			scores := map[Endpoint]*Candidate{}
			for token, frequency := range c.counts {
				if err := ctx.Err(); err != nil {
					return Catalog{}, err
				}
				for _, hit := range targets[token] {
					score := scores[hit.endpoint]
					if score == nil {
						score = &Candidate{Relation: Relation{Endpoint{family, path}, hit.endpoint}, Unknown: g.rows - c.field.Usable}
						scores[hit.endpoint] = score
					}
					if hit.count == 1 {
						score.Hits += frequency
						score.Distinct++
					} else {
						score.Collisions += frequency
					}
				}
			}
			for _, score := range scores {
				if score.Distinct < minDistinct {
					continue
				}
				score.Misses = c.field.Usable - score.Hits - score.Collisions
				out.Candidates = append(out.Candidates, *score)
			}
		}
	}
	slices.SortFunc(out.Candidates, func(a, b Candidate) int {
		return cmp.Or(cmp.Compare(b.Distinct, a.Distinct), cmp.Compare(b.Hits, a.Hits), cmp.Compare(a.Collisions, b.Collisions), cmp.Compare(a.Misses, b.Misses), compareEndpoint(a.Relation.From, b.Relation.From), compareEndpoint(a.Relation.To, b.Relation.To))
	})
	return out, nil
}
