package profile

import (
	"context"
	"encoding/json"
	"maps"
	"strconv"
	"unicode/utf8"

	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

// Project exposes one group as independently observable fields. Alias is
// application-defined. A missing group still has a coverage-dependent value.
func (x *Index) Project(alias string, g Group) (dependency.Projection, error) {
	if alias == "" || !utf8.ValidString(alias) || g.Subject == "" || !utf8.ValidString(g.Subject) || !utf8.ValidString(g.Object) {
		return dependency.Projection{}, ErrInvalidInput
	}
	r := x.Result(g)
	// A positive proof depends on one ordered path. A nonpositive proof
	// depends on all available rows and on the coverage assertion.
	proof := struct {
		Group       Group
		Revision    string
		Steps       []string
		From, Until int64
		Value       Truth
		Complete    bool
		Pins        []Ref
	}{Group: g, Revision: r.Revision, Steps: x.def.Steps, From: r.From, Until: r.Until, Value: r.Value}
	if r.Value == True {
		for _, m := range r.Certain {
			proof.Pins = append(proof.Pins, m.Ref)
		}
	} else {
		proof.Complete = r.Complete
		if p := x.groups[g]; p != nil {
			proof.Pins = p.plan.Input().Refs
		}
	}
	digest, err := json.Marshal(proof)
	if err != nil {
		return dependency.Projection{}, err
	}
	witness, err := json.Marshal(struct{ Certain, Possible []Match }{r.Certain, r.Possible})
	if err != nil {
		return dependency.Projection{}, err
	}
	fields := dependency.Fields{
		"value":    []byte(r.Value),
		"complete": []byte(strconv.FormatBool(r.Complete)),
		"witness":  witness,
		"proof":    []byte(temporal.HashPayload(digest)),
	}
	return dependency.Projection{SnapshotID: x.SnapshotID(), Values: map[string]dependency.Fields{alias: fields}}, nil
}

// Tracker advances an index and its downstream graph as one immutable branch.
type Tracker struct {
	index  *Index
	graph  *dependency.Graph
	routes map[Group][]string
}

func (t *Tracker) Index() *Index            { return t.index }
func (t *Tracker) Graph() *dependency.Graph { return t.graph }

func (x *Index) subscriptions(ctx context.Context, groups map[string]Group) (*Tracker, dependency.Input, error) {
	t := &Tracker{index: x, routes: make(map[Group][]string)}
	for alias, g := range groups {
		t.routes[g] = append(t.routes[g], alias)
	}
	values, err := t.project(ctx, nil)
	if err != nil {
		return nil, dependency.Input{}, err
	}
	p := dependency.Projection{SnapshotID: x.SnapshotID(), Values: values}
	return t, dependency.Input{Snapshot: x.snapshot, Projections: []dependency.Projection{p}}, nil
}

// Rebuild all subscriptions on coverage changes, including absent groups.
// Otherwise visit only touched groups, sharing their proof across aliases.
func (t *Tracker) project(ctx context.Context, r *Report) (map[string]dependency.Fields, error) {
	groups := maps.Keys(t.routes)
	if r != nil && !r.CoverageChanged {
		groups = maps.Keys(r.Groups)
	}
	values := map[string]dependency.Fields{}
	for g := range groups {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		aliases := t.routes[g]
		if len(aliases) == 0 {
			continue
		}
		p, err := t.index.Project(aliases[0], g)
		if err != nil {
			return nil, err
		}
		for _, alias := range aliases {
			values[alias] = p.Values[aliases[0]]
		}
	}
	return values, nil
}

func (x *Index) Track(ctx context.Context, groups map[string]Group, rules ...dependency.Rule) (*Tracker, error) {
	t, in, err := x.subscriptions(ctx, groups)
	if err != nil {
		return nil, err
	}
	t.graph, err = dependency.Build(ctx, in, rules...)
	if err != nil {
		return nil, err
	}
	return t, nil
}

type Propagation struct {
	Profile      Report
	Dependencies dependency.Report
}

func (t *Tracker) Refresh(ctx context.Context, s *evidence.Snapshot) (*Tracker, Propagation, error) {
	if err := ctx.Err(); err != nil {
		return nil, Propagation{}, err
	}
	x, r, err := t.index.Refresh(s)
	if err != nil {
		return nil, Propagation{}, err
	}
	next := &Tracker{index: x, routes: t.routes}
	values, err := next.project(ctx, &r)
	if err != nil {
		return nil, Propagation{}, err
	}
	delta := dependency.ProjectionDelta{Before: r.Before, After: r.After, Replace: values}
	graph, d, err := t.graph.Apply(ctx, s, delta)
	if err != nil {
		return nil, Propagation{}, err
	}
	next.graph = graph
	return next, Propagation{r, d}, nil
}

// Receipt is returned only after both checkpoints have been written.
// The original evidence archive must also retain Snapshot.
type Receipt struct{ Snapshot, Profile, Dependencies string }

func (t *Tracker) Save(ctx context.Context, a evidence.Archive) (Receipt, error) {
	p, err := t.index.Save(ctx, a)
	if err != nil {
		return Receipt{}, err
	}
	d, err := t.graph.Save(ctx, a)
	if err != nil {
		return Receipt{}, err
	}
	return Receipt{t.index.SnapshotID(), p, d}, nil
}

func RestoreTracker(ctx context.Context, a Reader, r Receipt, def Definition, groups map[string]Group, rules ...dependency.Rule) (*Tracker, error) {
	s, err := evidence.Open(ctx, a, r.Snapshot)
	if err != nil {
		return nil, err
	}
	x, _, err := Restore(ctx, a, r.Profile, s, def)
	if err != nil {
		return nil, err
	}
	t, in, err := x.subscriptions(ctx, groups)
	if err != nil {
		return nil, err
	}
	t.graph, err = dependency.Restore(ctx, a, r.Dependencies, in, rules...)
	if err != nil {
		return nil, err
	}
	return t, nil
}
