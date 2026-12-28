package semantic

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/immutable"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

const ontologyPrefix = "kf:ontology:v1:"

type obligation struct {
	Capability
	Verified        bool
	PerBinding      bool   `json:",omitempty"`
	BindingContract string `json:",omitempty"`
}
type vocabulary struct {
	Base, Revision string
	Sources        []obligation
}

// Save writes only ordered study references and unresolved obligations.
// The caller keeps the base snapshot and source archives independently.
func (o Ontology) Save(ctx context.Context, a evidence.Archive) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if o.base == nil || a == nil {
		return "", belief.ErrInvalid
	}
	v := vocabulary{Base: o.base.ID(), Revision: o.model.Revision}
	for _, k := range o.ordered() {
		e := o.entries[k]
		v.Sources = append(v.Sources, obligation{e.cap, e.path != nil, e.perBinding, e.contract})
	}
	data, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	id := temporal.HashPayload(data)
	if err := immutable.Put(a, ontologyPrefix+id, id, data, "ontology"); err != nil {
		return "", err
	}
	return id, nil
}

// OpenOntology reconstructs observed paths from pinned studies. Missing
// obligations remain missing, even if an archive has since been populated.
func (m Model) OpenOntology(ctx context.Context, base *evidence.Snapshot, a evidence.Reader, id string, archives map[string]evidence.Archive) (Ontology, error) {
	if err := ctx.Err(); err != nil {
		return Ontology{}, err
	}
	if a == nil || len(id) != 64 {
		return Ontology{}, belief.ErrInvalid
	}
	if _, err := hex.DecodeString(id); err != nil {
		return Ontology{}, belief.ErrInvalid
	}
	o, err := m.Ontology(base)
	if err != nil {
		return Ontology{}, err
	}
	raw, err := immutable.ReadView(a, ontologyPrefix+id, 1, id)
	if err != nil {
		return Ontology{}, err
	}
	var v vocabulary
	if json.Unmarshal(raw, &v) != nil || v.Base != base.ID() || v.Revision != m.Revision {
		return Ontology{}, ErrCutMismatch
	}
	for _, e := range v.Sources {
		if err := ctx.Err(); err != nil {
			return Ontology{}, err
		}
		k := slot{e.Predicate(), e.Domain}
		if _, ok := o.entries[k]; ok || !o.accepts(e.Capability) {
			return Ontology{}, ErrCutMismatch
		}
		if e.BindingContract != "" && (!e.PerBinding || len(e.BindingContract) != 64) {
			return Ontology{}, ErrCutMismatch
		}
		if !e.Verified {
			o.entries[k] = observation{cap: e.Capability, perBinding: e.PerBinding, contract: e.BindingContract}
			continue
		}
		study, err := m.Open(ctx, archives[e.Domain], e.StudyID)
		if err != nil {
			return Ontology{}, fmt.Errorf("semantic: open %q study for role %q: %w", e.Domain, e.Role, err)
		}
		o, err = o.observe(ctx, e.Capability, study)
		if err != nil {
			return Ontology{}, err
		}
		row := o.entries[k]
		row.perBinding = e.PerBinding
		row.contract = e.BindingContract
		o.entries[k] = row
	}
	return o, nil
}
