// Package attribution connects role-scoped identity evidence to event profiles.
// Event groups stay in the target system's namespace. Updating the ontology
// changes attribution without rewriting historical events.
package attribution

import (
	"encoding/json"
	"unicode/utf8"

	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/profile"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

func validRole(p semantic.Predicate) bool {
	for _, s := range []string{p.Left.Source, p.Left.Template, p.Right.Source, p.Right.Template, p.Role} {
		if s == "" || !utf8.ValidString(s) {
			return false
		}
	}
	return p.Left.Source != p.Right.Source
}

// Group is used by the event decoder. The caller supplies the authorized
// business role, never inferred from an account key or an observed purchase.
// Pin the target revision so a recycled key cannot inherit prior events.
func Group(p semantic.Predicate, target evidence.Ref, object string) (profile.Group, error) {
	if !validRole(p) || !utf8.ValidString(object) || target.Source != p.Right.Source || target.Seq == 0 ||
		target.Key == "" || !utf8.ValidString(target.Key) || target.PayloadHash == "" || !utf8.ValidString(target.PayloadHash) {
		return profile.Group{}, profile.ErrInvalidInput
	}
	raw, err := json.Marshal(struct {
		Predicate semantic.Predicate
		Target    evidence.Ref
	}{p, target})
	if err != nil {
		return profile.Group{}, err
	}
	return profile.Group{Subject: string(raw), Object: object}, nil
}

// Decision carries both proof paths. A nil Result means attribution is
// blocked, distinct from an attributed profile with an unknown answer.
type Decision struct {
	Identity   semantic.Identity
	SnapshotID string
	Result     *profile.Result
	Proof      string
}

// Lookup evaluates one immutable pair of views. Re-evaluate after either
// view changes. The proof identifies the supporting role and event evidence.
func Lookup(x *profile.Index, ontology semantic.Ontology, p semantic.Predicate, key, object string) (Decision, error) {
	if !validRole(p) || key == "" || !utf8.ValidString(key) || !utf8.ValidString(object) {
		return Decision{}, profile.ErrInvalidInput
	}
	if x.Scope().Name == "" || x.Scope() != ontology.Scope() {
		return Decision{}, semantic.ErrCutMismatch
	}
	id, witnesses := ontology.LookupBinding(p, key)
	d := Decision{Identity: id, SnapshotID: x.SnapshotID()}
	if id.State != semantic.Corroborated {
		return d, nil
	}
	g, err := Group(p, id.Evidence[0].Binding.Right, object)
	if err != nil {
		return Decision{}, err
	}
	fields, err := x.Project("event", g)
	if err != nil {
		return Decision{}, err
	}
	attestations := id.Evidence
	if witnesses != nil {
		attestations = nil
	}
	raw, err := json.Marshal(struct {
		Predicate  semantic.Predicate
		Evidence   []semantic.Attestation
		EventProof string
		Witnesses  []semantic.BindingWitness `json:",omitempty"`
	}{p, attestations, string(fields.Values["event"]["proof"]), witnesses})
	if err != nil {
		return Decision{}, err
	}
	result := x.Result(g)
	d.Result = &result
	d.Proof = temporal.HashPayload(raw)
	return d, nil
}
