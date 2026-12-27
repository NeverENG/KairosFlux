package semantic

import (
	"context"
	"encoding/hex"

	"github.com/ChronoBrew/KairosFlux/belief"
)

// Predicate names a directed business role. Two roles over the same families
// are separate propositions, even when all observed bindings coincide.
type Predicate struct {
	Left, Right Family
	Role        string
}

// Capability is an offer to supply a specific immutable study, not evidence.
type Capability struct {
	Inquiry
	Role, StudyID string
}

func (c Capability) Predicate() Predicate { return Predicate{c.Left, c.Right, c.Role} }

// Provider binds a discovered offer to a locally authorized transport.
type Provider struct {
	Capability
	Ask func(context.Context, Inquiry) (Study, error)
}

func (c Capability) Valid() bool {
	q := c.Inquiry
	if len(c.StudyID) != 64 {
		return false
	}
	_, err := hex.DecodeString(c.StudyID)
	return err == nil && valid(c.Role) && valid(q.Domain) && valid(q.Position) && valid(q.Revision) &&
		valid(q.Scope.Name) && q.Scope.From < q.Scope.Until &&
		valid(q.Left.Source) && valid(q.Left.Template) && valid(q.Right.Source) && valid(q.Right.Template) &&
		q.Left.Source != q.Right.Source && q.Domain != q.Left.Source && q.Domain != q.Right.Source
}

// Offer derives routing metadata from a verified study. The business label
// is supplied by the publishing authority, never inferred from key spelling.
func (s Study) Offer(ctx context.Context, p Predicate) (Capability, error) {
	if !valid(p.Role) {
		return Capability{}, belief.ErrInvalid
	}
	if _, err := s.alignment(ctx, p.Left, p.Right); err != nil {
		return Capability{}, err
	}
	id, err := s.Save(ctx)
	if err != nil {
		return Capability{}, err
	}
	domain := s.discovery.Domain
	q := Inquiry{p.Left, p.Right, s.snapshot.Scope(), s.revision, domain, s.snapshot.Sources()[domain].Position()}
	if !q.Accepts(s) {
		return Capability{}, ErrCutMismatch
	}
	return Capability{q, p.Role, id}, nil
}
