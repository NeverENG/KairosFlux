package semantic

import (
	"context"

	"github.com/ChronoBrew/KairosFlux/evidence"
)

// BindingWitness is stable when only unrelated rows in a study change.
// The full study, including global statistics, remains in Identity.Evidence.
type BindingWitness struct {
	Contract    string
	Left, Right Relation
	Binding     Binding
}

// LookupBinding also returns the decision-local witnesses when all sources
// explicitly permit binding-level validation. A nil slice requires the full
// attestations, including for checkpoints created before this contract.
func (o Ontology) LookupBinding(p Predicate, key string) (Identity, []BindingWitness) {
	id := o.Lookup(p, key)
	if id.State != Corroborated {
		return id, nil
	}
	var witnesses []BindingWitness
	for _, a := range id.Evidence {
		row := o.entries[slot{p, a.Binding.Bridge.Source}]
		if !row.perBinding || row.contract == "" {
			return id, nil
		}
		witnesses = append(witnesses, BindingWitness{row.contract, a.Concept.Left, a.Concept.Right, a.Binding})
	}
	return id, witnesses
}

// BindingChanges returns a conservative set of affected subject keys. A nil
// set means the role must be rechecked in full. An empty non-nil set proves
// that no projected identity or binding witness changed.
func (o Ontology) BindingChanges(ctx context.Context, previous Ontology, p Predicate) (map[string]bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	before, after := previous.observations(p, ""), o.observations(p, "")
	if len(before) != len(after) || o.SnapshotID() != previous.SnapshotID() {
		return nil, nil
	}
	keys := map[string]bool{}
	targets := map[evidence.Ref]bool{}
	for i, a := range before {
		b := after[i]
		if a.cap.Domain != b.cap.Domain || a.path == nil || b.path == nil || !a.perBinding || !b.perBinding ||
			a.contract == "" || a.contract != b.contract || a.path.Left != b.path.Left || a.path.Right != b.path.Right {
			return nil, nil
		}
		if a.cap == b.cap {
			continue
		}
		compare := func(x, y *alignment) error {
			for pin, row := range x.byLeft {
				if err := ctx.Err(); err != nil {
					return err
				}
				if row != y.byLeft[pin] || (x.collisions[pin] != nil) != (y.collisions[pin] != nil) {
					keys[pin.Key] = true
				}
			}
			for target, row := range x.byRight {
				if err := ctx.Err(); err != nil {
					return err
				}
				if row != y.byRight[target] || (x.collisions[target] != nil) != (y.collisions[target] != nil) {
					targets[target] = true
				}
			}
			return nil
		}
		if err := compare(a.path, b.path); err != nil {
			return nil, err
		}
		if err := compare(b.path, a.path); err != nil {
			return nil, err
		}
	}
	// A competing assignment may affect a subject whose own forward row
	// did not change. Consult both generations, including other authorities.
	for target := range targets {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for i := range before {
			if row, ok := before[i].path.byRight[target]; ok {
				keys[row.Left.Key] = true
			}
			if row, ok := after[i].path.byRight[target]; ok {
				keys[row.Left.Key] = true
			}
		}
	}
	return keys, nil
}
