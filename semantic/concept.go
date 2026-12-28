package semantic

import (
	"context"
	"maps"
	"slices"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

// Concept describes a shared role through two independently verified references
// on the same bridge record. A role is only a proposal for co-reference.
type Concept struct {
	Left, Right             Relation
	LeftBelief, RightBelief string
	Rows, Pairs, NovelPairs int
	LeftCount, RightCount   int
	Collision               *Collision
}

// Cardinality describes observed bindings, not a schema constraint.
func (c Concept) Cardinality() string {
	switch {
	case c.Pairs == 0:
		return "unknown"
	case c.Pairs > c.LeftCount && c.Pairs > c.RightCount:
		return "many-to-many"
	case c.Pairs > c.LeftCount:
		return "one-to-many"
	case c.Pairs > c.RightCount:
		return "many-to-one"
	default:
		return "one-to-one"
	}
}

// Comparison retains a blocked pair so an agent can request more evidence
// without treating an unresolved competitor as absent.
type Comparison struct {
	Left, Right Family
	Concepts    []Concept
	Blocked     error
}

// DiscoverConcepts proposes families sharing a bridge without naming either
// endpoint up front. Orient each pair canonically, including unresolved ones.
func (s Study) DiscoverConcepts(ctx context.Context) ([]Comparison, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.snapshot == nil {
		return nil, belief.ErrInvalid
	}
	targets := map[Family]map[Family]bool{}
	for i, c := range s.discovery.Candidates {
		if i < len(s.findings) && s.findings[i].Belief.Verification().State == belief.Refuted {
			continue
		}
		from := c.Relation.From.Family
		if targets[from] == nil {
			targets[from] = map[Family]bool{}
		}
		targets[from][c.Relation.To.Family] = true
	}
	var results []Comparison
	seen := map[[2]Family]bool{}
	for _, from := range slices.SortedFunc(maps.Keys(targets), compareFamily) {
		families := slices.SortedFunc(maps.Keys(targets[from]), compareFamily)
		for i, left := range families {
			for _, right := range families[i+1:] {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				pair := [2]Family{left, right}
				if left.Source == right.Source || seen[pair] {
					continue
				}
				seen[pair] = true
				concepts, err := s.Concepts(ctx, left, right)
				if err != nil && err != ErrUnverified && err != ErrAmbiguous && err != ErrRepeated {
					return nil, err
				}
				results = append(results, Comparison{left, right, concepts, err})
			}
		}
	}
	return results, nil
}

// Binding keeps a concrete source row for replay, even for a repeated pair.
type Binding struct{ Left, Bridge, Right evidence.Ref }
type Collision struct{ First, Second Binding }

type alignment struct {
	Concept
	byLeft, byRight map[evidence.Ref]Binding
	// Keep a concrete counterexample per ambiguous endpoint. Concept.Collision
	// still describes the first violation for whole-path consumers.
	collisions map[evidence.Ref]*Collision
}

// Concepts returns all verified paths in deterministic order. A collision
// rules out a one-to-one interpretation, not the underlying references.
func (s Study) Concepts(ctx context.Context, left, right Family) ([]Concept, error) {
	paths, err := s.align(ctx, left, right)
	if err != nil {
		return nil, err
	}
	out := make([]Concept, len(paths))
	for i, p := range paths {
		out[i] = p.Concept
	}
	return out, nil
}

func (s Study) align(ctx context.Context, left, right Family) ([]alignment, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.snapshot == nil || left.Source == right.Source || !valid(left.Source) || !valid(right.Source) || !valid(left.Template) || !valid(right.Template) {
		return nil, belief.ErrInvalid
	}
	// Never erase a competing path just because it fell outside the budget.
	type legs struct{ a, b map[Endpoint]bool }
	groups := map[Family]legs{}
	for i, c := range s.discovery.Candidates {
		r := c.Relation
		if r.To.Family != left && r.To.Family != right {
			continue
		}
		if i < len(s.findings) && s.findings[i].Belief.Verification().State == belief.Refuted {
			continue
		}
		g, ok := groups[r.From.Family]
		if !ok {
			g = legs{map[Endpoint]bool{}, map[Endpoint]bool{}}
			groups[r.From.Family] = g
		}
		if r.To.Family == left {
			g.a[r.From] = true
		} else {
			g.b[r.From] = true
		}
	}
	var paths []alignment
	var keys []string
	for _, family := range slices.SortedFunc(maps.Keys(groups), compareFamily) {
		g := groups[family]
		if len(g.a) == 0 || len(g.b) == 0 {
			continue
		}
		if keys == nil {
			keys = s.snapshot.Sources()[family.Source].Keys()
		}
		for _, a := range slices.SortedFunc(maps.Keys(g.a), compareEndpoint) {
			l, err := s.winner(a)
			if err != nil {
				return nil, err
			}
			for _, b := range slices.SortedFunc(maps.Keys(g.b), compareEndpoint) {
				r, err := s.winner(b)
				if err != nil {
					return nil, err
				}
				p, err := join(ctx, keys, l, r)
				if err != nil {
					return nil, err
				}
				paths = append(paths, p)
			}
		}
	}
	return paths, nil
}

func (a *alignment) collide(endpoint evidence.Ref, first, second Binding) {
	if a.collisions[endpoint] != nil {
		return
	}
	if a.collisions == nil {
		a.collisions = make(map[evidence.Ref]*Collision)
	}
	c := &Collision{first, second}
	a.collisions[endpoint] = c
	if a.Collision == nil {
		a.Collision = c
	}
}

func join(ctx context.Context, keys []string, l, r *Finding) (alignment, error) {
	p := alignment{Concept: Concept{Left: l.Candidate.Relation, Right: r.Candidate.Relation, LeftBelief: l.Belief.ID(), RightBelief: r.Belief.ID()}, byLeft: map[evidence.Ref]Binding{}, byRight: map[evidence.Ref]Binding{}}
	type pair struct{ left, right evidence.Ref }
	training := map[pair]bool{}
	for _, k := range keys {
		if err := ctx.Err(); err != nil {
			return alignment{}, err
		}
		a, ok := l.Belief.Explain(k)
		if !ok || a.Verdict == belief.Outside {
			continue
		}
		b, ok := r.Belief.Explain(k)
		if !ok || a.Verdict != belief.Supports || b.Verdict != belief.Supports || len(a.Pins) != 2 || len(b.Pins) != 2 || a.Pins[0] != b.Pins[0] {
			return alignment{}, ErrUnverified
		}
		row := Binding{a.Pins[1], a.Pins[0], b.Pins[1]}
		p.Rows++
		id := pair{row.Left, row.Right}
		training[id] = training[id] || !a.Validation
		if first, ok := p.byLeft[row.Left]; ok && first.Right != row.Right {
			p.collide(row.Left, first, row)
		}
		if first, ok := p.byRight[row.Right]; ok && first.Left != row.Left {
			p.collide(row.Right, first, row)
		}
		p.byLeft[row.Left] = row
		p.byRight[row.Right] = row
	}
	p.Pairs = len(training)
	p.LeftCount, p.RightCount = len(p.byLeft), len(p.byRight)
	for _, seen := range training {
		if !seen {
			p.NovelPairs++
		}
	}
	return p, nil
}
