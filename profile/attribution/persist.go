package attribution

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"

	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/immutable"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/profile"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

const prefix = "kf:attribution:v1:"

type checkpoint struct {
	Roster, Root                    string `json:",omitempty"`
	Base, Events                    string
	Ontology, Profile, Dependencies string
	Queries                         map[string]Query
}

// Save publishes the subscription manifest last. It references the two
// evidence cuts and remote studies without copying them into the rule archive.
// Keep those archives and the returned ID for as long as replay is required.
func (t *Tracker) Save(ctx context.Context, a evidence.Archive) (string, error) {
	if t == nil || t.index == nil || t.graph == nil || a == nil {
		return "", profile.ErrInvalidInput
	}
	c := checkpoint{Roster: t.roster, Root: t.root, Base: t.ontology.SnapshotID(), Events: t.index.SnapshotID(), Queries: t.queries}
	var err error
	if c.Ontology, err = t.ontology.Save(ctx, a); err != nil {
		return "", err
	}
	if c.Profile, err = t.index.Save(ctx, a); err != nil {
		return "", err
	}
	if c.Dependencies, err = t.graph.Save(ctx, a); err != nil {
		return "", err
	}
	raw, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	id := temporal.HashPayload(raw)
	if err := immutable.Put(a, prefix+id, id, raw, "attribution"); err != nil {
		return "", err
	}
	return id, nil
}

// Bindings supplies local code and authorized archives, never remote URLs.
// Nil Base or Events reads that cut from the manifest archive. Studies is
// keyed by authority domain. Missing verified studies block restoration.
type Bindings struct {
	Roster       *Roster
	Model        semantic.Model
	Definition   profile.Definition
	Base, Events evidence.Reader
	Studies      map[string]evidence.Archive
}

// Restore checks both axes, reconstructs role routing, and rebinds the exact
// dependency read sets without running the event decoder or rule evaluators.
// Use a trusted checkpoint ID and bump revisions when code semantics change.
func Restore(ctx context.Context, a evidence.Reader, id string, b Bindings, rules ...dependency.Rule) (*Tracker, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if a == nil || len(id) != 64 {
		return nil, profile.ErrInvalidInput
	}
	if _, err := hex.DecodeString(id); err != nil {
		return nil, profile.ErrInvalidInput
	}
	raw, err := immutable.ReadView(a, prefix+id, 1, id)
	if err != nil {
		return nil, err
	}
	var c checkpoint
	if json.Unmarshal(raw, &c) != nil || len(c.Queries) == 0 {
		return nil, profile.ErrInvalidInput
	}
	if b.Base == nil {
		b.Base = a
	}
	if b.Events == nil {
		b.Events = a
	}
	base, err := evidence.Open(ctx, b.Base, c.Base)
	if err != nil {
		return nil, fmt.Errorf("attribution: restore endpoint snapshot: %w", err)
	}
	events, err := evidence.Open(ctx, b.Events, c.Events)
	if err != nil {
		return nil, fmt.Errorf("attribution: restore event snapshot: %w", err)
	}
	o, err := b.Model.OpenOntology(ctx, base, a, c.Ontology, b.Studies)
	if err != nil {
		return nil, fmt.Errorf("attribution: restore ontology: %w", err)
	}
	x, _, err := profile.Restore(ctx, a, c.Profile, events, b.Definition)
	if err != nil {
		return nil, fmt.Errorf("attribution: restore profile: %w", err)
	}
	if c.Roster != "" || c.Root != "" || b.Roster != nil {
		if b.Roster == nil || len(rules) > 0 || b.Roster.contract() != c.Roster || len(c.Root) != 64 {
			return nil, ErrFeed
		}
		expected, err := b.Roster.Audience.Queries(ctx, o)
		if err != nil {
			return nil, err
		}
		if !maps.Equal(expected, c.Queries) {
			return nil, ErrFeed
		}
		rules, err = b.Roster.rules(c.Queries)
		if err != nil {
			return nil, err
		}
	}
	t, in, err := prepare(ctx, x, o, c.Queries, len(rules))
	if err != nil {
		return nil, err
	}
	t.roster, t.root = c.Roster, c.Root
	t.graph, err = dependency.Restore(ctx, a, c.Dependencies, in, rules...)
	if err != nil {
		return nil, fmt.Errorf("attribution: restore dependencies: %w", err)
	}
	return t, nil
}
