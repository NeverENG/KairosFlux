package semantic

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

// Interpretation compares an unnamed path with an existing role. Matching
// roles remain alternatives; this operation never attaches a label by itself.
type Interpretation struct {
	Predicate
	Path             Concept
	State            IdentityState
	Matched, Unknown int
	Counterexample   *Collision
}

// Interpret holds out the entire proposing domain. Only bindings already
// corroborated elsewhere can ground a candidate. The minimum counts distinct
// pairs found only on the proposing study's validation side.
func (o Ontology) Interpret(ctx context.Context, s Study, minNovel int) ([]Interpretation, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if o.base == nil || s.snapshot == nil || minNovel < 1 {
		return nil, belief.ErrInvalid
	}
	if s.revision != o.model.Revision || o.base.Scope() != s.snapshot.Scope() {
		return nil, ErrCutMismatch
	}
	independent := o
	independent.entries = maps.Clone(o.entries)
	for k := range independent.entries {
		if k.domain == s.discovery.Domain {
			delete(independent.entries, k)
		}
	}
	var out []Interpretation
	views := s.snapshot.Sources()
	for _, term := range o.Terms() {
		if !views[term.Left.Source].Complete() || !views[term.Right.Source].Complete() {
			continue
		}
		if !sameEndpoints(o.base, s.snapshot, term.Left, term.Right) {
			return nil, ErrCutMismatch
		}
		paths, err := s.align(ctx, term.Left, term.Right)
		if errors.Is(err, ErrUnverified) || errors.Is(err, ErrRepeated) || errors.Is(err, ErrAmbiguous) {
			out = append(out, Interpretation{Predicate: term.Predicate, State: Pending})
			continue
		}
		if err != nil {
			return nil, err
		}
		for _, path := range paths {
			result := Interpretation{Predicate: term.Predicate, Path: path.Concept, State: Pending}
			if path.Collision != nil {
				result.State = Conflicting
				result.Counterexample = path.Collision
				out = append(out, result)
				continue
			}
			for _, pin := range slices.SortedFunc(maps.Keys(path.byLeft), func(a, b evidence.Ref) int { return cmp.Compare(a.Key, b.Key) }) {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				row := path.byLeft[pin]
				known := independent.Lookup(term.Predicate, pin.Key)
				if known.State != Corroborated || slices.ContainsFunc(known.Evidence, func(e Attestation) bool { return e.Binding.Bridge.PayloadHash == row.Bridge.PayloadHash }) {
					result.Unknown++
					continue
				}
				expected := known.Evidence[0].Binding
				if expected.Right != row.Right {
					result.State = Conflicting
					result.Counterexample = &Collision{expected, row}
					break
				}
				result.Matched++
			}
			if result.Matched == path.Pairs && path.NovelPairs >= minNovel {
				result.State = Corroborated
			}
			out = append(out, result)
		}
	}
	return out, nil
}
