package semantic

import (
	"encoding/json"

	"github.com/ChronoBrew/KairosFlux/dependency"
)

// Entity and candidate addresses are independent of catalog ordering.
// The snapshot belongs to the projection, not to every field: a new pin
// must not invalidate a rule that only read unchanged structure.
func catalogKey(kind string, address any) string {
	raw, _ := json.Marshal(address) // Family and Relation contain strings only.
	return "semantic/v1/" + kind + "/" + string(raw)
}

func (c Catalog) Projection() (dependency.Projection, error) {
	p := dependency.Projection{SnapshotID: c.Snapshot, Values: make(map[string]dependency.Fields, len(c.Entities)+len(c.Candidates))}
	put := func(id string, item any) error {
		if p.Values[id] != nil {
			return dependency.ErrInvalid
		}
		data, err := json.Marshal(item)
		if err != nil {
			return err
		}
		p.Values[id] = dependency.Fields{"record": data}
		return nil
	}
	for _, e := range c.Entities {
		if err := put(catalogKey("entity", e.Family), e); err != nil {
			return dependency.Projection{}, err
		}
	}
	for _, r := range c.Candidates {
		if err := put(catalogKey("candidate", r.Relation), r); err != nil {
			return dependency.Projection{}, err
		}
	}
	return p, nil
}

// ReadEntity records absence too. The first appearance of a family wakes
// rules which previously found no matching entity.
func ReadEntity(v *dependency.View, f Family) (Entity, bool, error) {
	return readRecord[Entity](v, catalogKey("entity", f))
}

// ReadCandidate returns discovery statistics, never a verified belief.
func ReadCandidate(v *dependency.View, r Relation) (Candidate, bool, error) {
	return readRecord[Candidate](v, catalogKey("candidate", r))
}

func readRecord[T any](v *dependency.View, id string) (T, bool, error) {
	var out T
	raw, ok := v.Projected(id, "record")
	if !ok {
		return out, false, nil
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return out, false, err
	}
	return out, true, nil
}
