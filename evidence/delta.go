package evidence

import "cmp"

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
				d.Changes = append(d.Changes, c)
			}
		}
	}
	return d, nil
}
