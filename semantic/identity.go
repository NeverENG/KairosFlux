package semantic

import (
	"context"
	"errors"
	"slices"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

// Inquiry is blind to the proposed answer. No entity key, value or guess
// crosses the wire. Position is the expected cursor of the peer's bridge.
type Inquiry struct {
	Left, Right                Family
	Scope                      evidence.Scope
	Revision, Domain, Position string
}

// Peer is a caller-authorized source of identity evidence for one role.
// Independence and the business name are assertions by the operator.
type Peer struct {
	Left, Right            Family
	Role, Domain, Position string
	Ask                    func(context.Context, Inquiry) (Study, error)
}

type IdentityState string

const (
	Pending      IdentityState = "pending"
	Corroborated IdentityState = "corroborated"
	Conflicting  IdentityState = "conflicting"
)

type Attestation struct {
	Snapshot string
	Concept  Concept
	Binding  Binding
}

type Identity struct {
	State     IdentityState
	Role      string
	Evidence  []Attestation
	Questions []Inquiry
}

var ErrCutMismatch = errors.New("semantic: incompatible evidence cuts")
var ErrRedundant = errors.New("semantic: repeated identity evidence")

// Accepts binds a response to a specific bridge cut and model.
func (q Inquiry) Accepts(s Study) bool {
	if s.snapshot == nil || q.Domain != s.discovery.Domain || q.Scope != s.snapshot.Scope() || q.Revision != s.revision {
		return false
	}
	sources := s.snapshot.Sources()
	return sources[q.Domain].Position() == q.Position && sources[q.Domain].Complete() && sources[q.Left.Source].Complete() && sources[q.Right.Source].Complete()
}

func sameEndpoints(a, b *evidence.Snapshot, left, right Family) bool {
	views := b.Sources()
	for _, cut := range a.Cuts() {
		if cut.Name != left.Source && cut.Name != right.Source {
			continue
		}
		v := views[cut.Name]
		if cut.Position != v.Position() || cut.Complete != v.Complete() || len(cut.Refs) != len(v.Keys()) {
			return false
		}
		for _, pin := range cut.Refs {
			if other, ok := v.Lookup(pin.Key); !ok || other != pin {
				return false
			}
		}
	}
	return true
}

// Identify tests one proposed identity against all configured authorities
// for this family pair. Partial results never authorize a merge.
func (s Study) Identify(ctx context.Context, left, right Family, key string, peers ...Peer) (Identity, error) {
	id := Identity{State: Pending}
	if !valid(key) {
		return id, belief.ErrInvalid
	}
	local, err := s.alignment(ctx, left, right)
	if err != nil {
		return id, err
	}
	pin, ok := s.snapshot.Sources()[left.Source].Lookup(key)
	if !ok {
		return id, ErrUnverified
	}
	row, ok := local.byLeft[pin]
	if !ok {
		return id, ErrUnverified
	}
	id.Evidence = append(id.Evidence, Attestation{s.snapshot.ID(), local.Concept, row})
	if local.Collision != nil {
		id.State = Conflicting
		return id, nil
	}

	return id.seek(ctx, s.snapshot, s.revision, s.discovery.Domain, left, right, row, peers)
}

// Inquire starts with just the two endpoint cuts. The first authorized bridge
// proposes a binding. A second source must independently reproduce it.
func (m Model) Inquire(ctx context.Context, s *evidence.Snapshot, left, right Family, key string, peers ...Peer) (Identity, error) {
	id := Identity{State: Pending}
	if err := ctx.Err(); err != nil {
		return id, err
	}
	if s == nil || m.Decode == nil || !valid(m.Revision) || !valid(left.Source) || !valid(right.Source) || left.Source == right.Source || !valid(left.Template) || !valid(right.Template) || !valid(key) {
		return id, belief.ErrInvalid
	}
	views := s.Sources()
	pin, ok := views[left.Source].Lookup(key)
	if !ok || !views[left.Source].Complete() || !views[right.Source].Complete() {
		return id, ErrUnverified
	}
	payload, err := s.Resolve(pin)
	if err != nil {
		return id, err
	}
	family, _, err := m.decode(left.Source, key, payload)
	if err != nil {
		return id, err
	}
	if family != left {
		return id, ErrUnverified
	}
	return id.seek(ctx, s, m.Revision, "", left, right, Binding{Left: pin}, peers)
}

func (id Identity) seek(ctx context.Context, base *evidence.Snapshot, revision, domain string, left, right Family, row Binding, peers []Peer) (Identity, error) {
	// Validate the routing plan before disclosing the requested families.
	seen := map[string]bool{domain: true}
	var routes []Peer
	for _, p := range peers {
		if p.Left != left || p.Right != right {
			continue
		}
		if seen[p.Domain] {
			return id, ErrRedundant
		}
		if !valid(p.Role) || !valid(p.Domain) || !valid(p.Position) || p.Ask == nil || p.Domain == left.Source || p.Domain == right.Source {
			return id, belief.ErrInvalid
		}
		if len(routes) > 0 && routes[0].Role != p.Role {
			return id, ErrAmbiguous
		}
		seen[p.Domain] = true
		routes = append(routes, p)
	}
	if len(routes) == 0 {
		return id, nil
	}
	for _, p := range routes {
		if err := ctx.Err(); err != nil {
			return id, err
		}
		q := Inquiry{left, right, base.Scope(), revision, p.Domain, p.Position}
		id.Questions = append(id.Questions, q)
		other, err := p.Ask(ctx, q)
		if err != nil {
			return id, err
		}
		if !q.Accepts(other) || !sameEndpoints(base, other.snapshot, left, right) {
			return id, ErrCutMismatch
		}
		path, err := other.alignment(ctx, left, right)
		if err != nil {
			return id, err
		}
		proof, ok := path.byLeft[row.Left]
		// An inverse assignment to a different subject is also a counterexample.
		if !ok {
			proof, ok = path.byRight[row.Right]
		}
		if !ok {
			return id, ErrUnverified
		}
		if len(id.Evidence) == 0 {
			row = proof
		}
		if slices.ContainsFunc(id.Evidence, func(a Attestation) bool { return a.Binding.Bridge.PayloadHash == proof.Bridge.PayloadHash }) {
			return id, ErrRedundant
		}
		id.Evidence = append(id.Evidence, Attestation{other.snapshot.ID(), path.Concept, proof})
		if path.Collision != nil || proof.Left != row.Left || proof.Right != row.Right {
			id.State = Conflicting
			return id, nil
		}
	}
	if len(id.Evidence) < 2 {
		return id, nil
	}
	id.Role = routes[0].Role
	id.State = Corroborated
	return id, nil
}

func (s Study) alignment(ctx context.Context, left, right Family) (alignment, error) {
	paths, err := s.align(ctx, left, right)
	if err != nil {
		return alignment{}, err
	}
	if len(paths) == 0 {
		return alignment{}, ErrUnverified
	}
	if len(paths) != 1 {
		return alignment{}, ErrAmbiguous
	}
	return paths[0], nil
}
