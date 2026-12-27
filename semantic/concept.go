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
	Collision               *Collision
}

// Binding keeps a concrete source row for replay, even for a repeated pair.
type Binding struct{ Left, Bridge, Right evidence.Ref }
type Collision struct{ First, Second Binding }

type alignment struct {
	Concept
	byLeft, byRight map[evidence.Ref]Binding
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
		if first, ok := p.byLeft[row.Left]; ok && first.Right != row.Right && p.Collision == nil {
			p.Collision = &Collision{first, row}
		}
		if first, ok := p.byRight[row.Right]; ok && first.Left != row.Left && p.Collision == nil {
			p.Collision = &Collision{first, row}
		}
		p.byLeft[row.Left] = row
		p.byRight[row.Right] = row
	}
	p.Pairs = len(training)
	for _, seen := range training {
		if !seen {
			p.NovelPairs++
		}
	}
	return p, nil
}
