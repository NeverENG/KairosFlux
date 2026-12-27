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
	groups map[string]Group
	fields map[string]dependency.Fields
}

func (t *Tracker) Index() *Index            { return t.index }
func (t *Tracker) Graph() *dependency.Graph { return t.graph }

func (t *Tracker) input(prev *Tracker, r Report) (dependency.Input, error) {
	t.fields = make(map[string]dependency.Fields, len(t.groups))
	for alias, g := range t.groups {
		if _, changed := r.Groups[g]; prev != nil && !changed && !r.CoverageChanged {
			t.fields[alias] = prev.fields[alias]
			continue
		}
		p, err := t.index.Project(alias, g)
		if err != nil {
			return dependency.Input{}, err
		}
		t.fields[alias] = p.Values[alias]
	}
	p := dependency.Projection{SnapshotID: t.index.SnapshotID(), Values: t.fields}
	return dependency.Input{Snapshot: t.index.snapshot, Projections: []dependency.Projection{p}}, nil
}

func (x *Index) Track(ctx context.Context, groups map[string]Group, rules ...dependency.Rule) (*Tracker, error) {
	t := &Tracker{index: x, groups: maps.Clone(groups)}
	in, err := t.input(nil, Report{})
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
	next := &Tracker{index: x, groups: t.groups}
	in, err := next.input(t, r)
	if err != nil {
		return nil, Propagation{}, err
	}
	graph, d, err := t.graph.Refresh(ctx, in)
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
	t := &Tracker{index: x, groups: maps.Clone(groups)}
	in, err := t.input(nil, Report{})
	if err != nil {
		return nil, err
	}
	t.graph, err = dependency.Restore(ctx, a, r.Dependencies, in, rules...)
	if err != nil {
		return nil, err
	}
	return t, nil
}
