package semantic

import (
	"cmp"
	"context"
	"maps"
	"slices"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

// Ontology is an immutable, snapshot-scoped vocabulary. A source has one
// active version per role. Retraction preserves the obligation to recheck it.
type Ontology struct {
	model   Model
	base    *evidence.Snapshot
	entries map[slot]observation
}

type slot struct {
	Predicate
	domain string
}
type observation struct {
	cap        Capability
	snapshot   string
	path       *alignment
	perBinding bool
	contract   string
}

// Term separates witnessed field paths from outstanding evidence requests.
type Term struct {
	Predicate
	Paths   []Concept
	Missing []Capability
}

func (m Model) Ontology(base *evidence.Snapshot) (Ontology, error) {
	if base == nil || m.Decode == nil || !valid(m.Revision) {
		return Ontology{}, belief.ErrInvalid
	}
	return Ontology{m, base, make(map[slot]observation)}, nil
}

func compareSlot(a, b slot) int {
	return cmp.Or(compareFamily(a.Left, b.Left), compareFamily(a.Right, b.Right), cmp.Compare(a.Role, b.Role), cmp.Compare(a.domain, b.domain))
}

func (o Ontology) ordered() []slot { return slices.SortedFunc(maps.Keys(o.entries), compareSlot) }

func copyConcept(c Concept) Concept {
	if c.Collision != nil {
		v := *c.Collision
		c.Collision = &v
	}
	return c
}

func (o Ontology) Terms() []Term {
	var out []Term
	for _, k := range o.ordered() {
		if len(out) == 0 || out[len(out)-1].Predicate != k.Predicate {
			out = append(out, Term{Predicate: k.Predicate})
		}
		t := &out[len(out)-1]
		e := o.entries[k]
		if e.path == nil {
			t.Missing = append(t.Missing, e.cap)
		} else {
			t.Paths = append(t.Paths, copyConcept(e.path.Concept))
		}
	}
	return out
}

func (o Ontology) accepts(c Capability) bool {
	if o.base == nil || !c.Valid() || o.model.Revision != c.Revision || o.base.Scope() != c.Scope {
		return false
	}
	v := o.base.Sources()
	return v[c.Left.Source].Complete() && v[c.Right.Source].Complete()
}

// Learn adds one verified role from a local study without a network call.
func (o Ontology) Learn(ctx context.Context, p Predicate, s Study) (Ontology, error) {
	c, err := s.Offer(ctx, p)
	if err != nil {
		return o, err
	}
	return o.observe(ctx, c, s)
}

func (o Ontology) observe(ctx context.Context, c Capability, s Study) (Ontology, error) {
	e, err := o.verify(ctx, c, s)
	if err != nil {
		return o, err
	}
	o.entries = maps.Clone(o.entries)
	o.entries[slot{c.Predicate(), c.Domain}] = e
	return o, nil
}

func (o Ontology) verify(ctx context.Context, c Capability, s Study) (observation, error) {
	if !o.accepts(c) || !c.Accepts(s) || !sameEndpoints(o.base, s.snapshot, c.Left, c.Right) {
		return observation{}, ErrCutMismatch
	}
	id, _, err := s.checkpoint()
	if err != nil {
		return observation{}, err
	}
	if id != c.StudyID {
		return observation{}, ErrCutMismatch
	}
	path, err := s.alignment(ctx, c.Left, c.Right)
	if err != nil {
		return observation{}, err
	}
	return observation{cap: c, snapshot: s.snapshot.ID(), path: &path}, nil
}

// Lookup checks both directions, including sources without a forward hit.
// A missing or copied observation cannot turn a hypothesis into an answer.
func (o Ontology) Lookup(p Predicate, key string) Identity {
	id := Identity{State: Pending}
	if o.base == nil {
		return id
	}
	pin, ok := o.base.Sources()[p.Left.Source].Lookup(key)
	if !ok {
		return id
	}
	return reconcile(p, pin, o.observations(p, ""))
}

// Compile a role's source list once per comparison, not once per entity.
func (o Ontology) observations(p Predicate, exclude string) []observation {
	var rows []observation
	for k, e := range o.entries {
		if k.Predicate == p && k.domain != exclude {
			rows = append(rows, e)
		}
	}
	slices.SortFunc(rows, func(a, b observation) int { return cmp.Compare(a.cap.Domain, b.cap.Domain) })
	return rows
}

func reconcile(p Predicate, pin evidence.Ref, rows []observation) Identity {
	id := Identity{State: Pending}
	var target evidence.Ref
	for _, e := range rows {
		if e.path != nil && target.Key == "" {
			target = e.path.byLeft[pin].Right
		}
	}
	if target.Key == "" {
		return id
	}
	hashes := map[string]bool{}
	for _, e := range rows {
		if e.path == nil {
			continue
		}
		proof, ok := e.path.byLeft[pin]
		if !ok {
			proof, ok = e.path.byRight[target]
		}
		if !ok {
			continue
		}
		concept := e.path.Concept
		if e.perBinding {
			concept.Collision = e.path.collisions[pin]
			if concept.Collision == nil {
				concept.Collision = e.path.collisions[target]
			}
		}
		id.Evidence = append(id.Evidence, Attestation{e.snapshot, copyConcept(concept), proof})
		hashes[proof.Bridge.PayloadHash] = true
		if concept.Collision != nil || proof.Left != pin || proof.Right != target {
			id.State = Conflicting
		}
	}
	if id.State != Conflicting && len(hashes) >= 2 && len(hashes) == len(rows) {
		id.Role = p.Role
		id.State = Corroborated
	}
	return id
}

// ModelRevision identifies the decoder that interprets the pinned studies.
func (o Ontology) ModelRevision() string { return o.model.Revision }

// SnapshotID identifies the endpoint cut. The ontology checkpoint also
// binds role-specific studies, which can change independently of this cut.
func (o Ontology) SnapshotID() string {
	if o.base == nil {
		return ""
	}
	return o.base.ID()
}

// Scope identifies the endpoint selection contract and business window.
func (o Ontology) Scope() evidence.Scope {
	if o.base == nil {
		return evidence.Scope{}
	}
	return o.base.Scope()
}

// ChangedRoles reports predicates whose evidence must be reconsidered.
// Compare immutable slots, including missing offers, in both directions.
// A new endpoint cut invalidates every populated role.
func (o Ontology) ChangedRoles(previous Ontology) map[Predicate]bool {
	var changed map[Predicate]bool
	mark := func(p Predicate) {
		if changed == nil {
			changed = make(map[Predicate]bool)
		}
		changed[p] = true
	}
	// Reopening the same verified study rebuilds the path at another
	// address. Its capability binds the study ID and model revision.
	// An outstanding request for that study has no verified path yet.
	baseChanged := o.SnapshotID() != previous.SnapshotID()
	for k, e := range o.entries {
		old, ok := previous.entries[k]
		if baseChanged || !ok || e.cap != old.cap || e.perBinding != old.perBinding || e.contract != old.contract || e.snapshot != old.snapshot || (e.path == nil) != (old.path == nil) {
			mark(k.Predicate)
		}
	}
	for k := range previous.entries {
		if _, ok := o.entries[k]; !ok {
			mark(k.Predicate)
		}
	}
	return changed
}

// Members selects a family from a pinned complete endpoint dictionary.
// Decode determines membership even when unrelated families share a source.
func (o Ontology) Members(ctx context.Context, family Family, limit int) ([]evidence.Ref, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if o.base == nil || !valid(family.Source) || !valid(family.Template) || limit < 1 {
		return nil, belief.ErrInvalid
	}
	view := o.base.Sources()[family.Source]
	if !view.Complete() {
		return nil, ErrCutMismatch
	}
	var members []evidence.Ref
	for _, key := range view.Keys() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		pin, _ := view.Lookup(key)
		data, err := o.base.Resolve(pin)
		if err != nil {
			return nil, err
		}
		f, _, err := o.model.decode(family.Source, key, data)
		if err != nil {
			return nil, err
		}
		if f != family {
			continue
		}
		if len(members) == limit {
			return nil, ErrRowLimit
		}
		members = append(members, pin)
	}
	return members, nil
}
