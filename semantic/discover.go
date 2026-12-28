package semantic

import (
	"cmp"
	"context"
	"maps"
	"slices"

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
	reader evidence.Reader
	limit  int
	field  Field
	counts map[string]int
	tree   *radix
	before map[string]int
}
type familyStats struct {
	sealed  string // last verified immutable block, cleared on edits
	rows    int
	columns map[string]*column
}

func (f *familyStats) add(attrs map[string]Scalar) {
	f.sealed = ""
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
			c.setCount(v.Token, c.counts[v.Token]+1)
		}
	}
}

// Discover treats the selected domain as query rows and other sources as
// reference dictionaries. Held-out query payloads do not reach Decode.
func (m Model) Discover(ctx context.Context, s *evidence.Snapshot, domain string, minDistinct int) (Catalog, error) {
	catalog, _, err := m.Survey(domain, minDistinct).Advance(ctx, s)
	return catalog, err
}

func summarize(ctx context.Context, s *evidence.Snapshot, domain string, minDistinct int, groups map[Family]*familyStats, scores map[Relation]overlap) (Catalog, error) {
	out := Catalog{Snapshot: s.ID(), Domain: domain, MinDistinct: minDistinct}
	families := slices.SortedFunc(maps.Keys(groups), compareFamily)
	for _, family := range families {
		g := groups[family]
		e := Entity{Family: family, Rows: g.rows}
		for _, path := range slices.Sorted(maps.Keys(g.columns)) {
			c := g.columns[path]
			field := c.field
			field.Kinds = maps.Clone(field.Kinds)
			field.Distinct = c.distinct()
			field.Identifier = field.Distinct >= minDistinct && field.Distinct == g.rows
			e.Fields = append(e.Fields, field)
		}
		out.Entities = append(out.Entities, e)
	}
	for rel, score := range scores {
		if err := ctx.Err(); err != nil {
			return Catalog{}, err
		}
		if score.Distinct < minDistinct {
			continue
		}
		g := groups[rel.From.Family]
		col := g.columns[rel.From.Path]
		out.Candidates = append(out.Candidates, Candidate{
			Relation: rel, Hits: score.Hits, Distinct: score.Distinct, Collisions: score.Collisions,
			Unknown: g.rows - col.field.Usable, Misses: col.field.Usable - score.Hits - score.Collisions,
		})
	}
	slices.SortFunc(out.Candidates, func(a, b Candidate) int {
		return cmp.Or(cmp.Compare(b.Distinct, a.Distinct), cmp.Compare(b.Hits, a.Hits), cmp.Compare(a.Collisions, b.Collisions), cmp.Compare(a.Misses, b.Misses), compareEndpoint(a.Relation.From, b.Relation.From), compareEndpoint(a.Relation.To, b.Relation.To))
	})
	return out, nil
}
