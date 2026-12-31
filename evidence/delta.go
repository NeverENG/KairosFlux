package evidence

import (
	"cmp"
	"context"
)

// Change identifies one insertion (zero Before), retraction (zero After)
// or revision. The two nonzero pins always share a source and key.
type Change struct{ Before, After Ref }
type Delta struct {
	Changes                          []Change
	CoverageChanged, PositionChanged bool
}

// Diff merges sorted pins. Dropping a source must be expressed as an explicit
// cut (usually incomplete), never silently interpreted as no matching facts.
func (s *Snapshot) Diff(next *Snapshot) (Delta, error) {
	var changes []Change
	d, err := s.compare(nil, next, func(c Change) { changes = append(changes, c) })
	if err != nil {
		return Delta{}, err
	}
	d.Changes = changes
	return d, nil
}

// CheckCompatible applies the same scope, source and immutable version
// checks as Diff without collecting changes. It does not establish order.
func (s *Snapshot) CheckCompatible(next *Snapshot) error {
	_, err := s.compare(nil, next, nil)
	return err
}

// AnyChange tests pin changes in Diff order without retaining the delta.
// Position and coverage alone do not match. The predicate must be pure:
// after the first match we stop calling it but continue checking every
// remaining pin for conflicts. An error always discards the match.
func (s *Snapshot) AnyChange(ctx context.Context, next *Snapshot, match func(Change) bool) (bool, error) {
	if s == nil || next == nil || match == nil || ctx == nil {
		return false, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	before, after := *s, *next
	found := false
	_, err := before.compare(ctx, &after, func(c Change) {
		if !found {
			found = match(c)
		}
	})
	if err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return found, nil
}

func (s *Snapshot) compare(ctx context.Context, next *Snapshot, visit func(Change)) (Delta, error) {
	if s == nil || next == nil || s.id == "" || next.id == "" || s.m.Scope != next.m.Scope || len(s.m.Cuts) != len(next.m.Cuts) {
		return Delta{}, ErrInvalid
	}
	var d Delta
	for i, a := range s.m.Cuts {
		b := next.m.Cuts[i]
		if a.Name != b.Name {
			return Delta{}, ErrInvalid
		}
		d.CoverageChanged = d.CoverageChanged || a.Complete != b.Complete
		d.PositionChanged = d.PositionChanged || a.Position != b.Position
		x, y := a.Refs, b.Refs
		for len(x) > 0 || len(y) > 0 {
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return Delta{}, err
				}
			}
			var c Change
			switch {
			case len(x) == 0:
				c.After, y = y[0], y[1:]
			case len(y) == 0:
				c.Before, x = x[0], x[1:]
			default:
				order := cmp.Compare(x[0].Key, y[0].Key)
				if order <= 0 {
					c.Before, x = x[0], x[1:]
				}
				if order >= 0 {
					c.After, y = y[0], y[1:]
				}
			}
			if c.Before != c.After {
				// An immutable source cannot assign two digests to one version.
				if c.Before.Seq == c.After.Seq {
					return Delta{}, ErrEvidence
				}
				if visit != nil {
					visit(c)
				}
			}
		}
	}
	return d, nil
}
