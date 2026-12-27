package attribution

import (
	"context"
	"encoding/json"
	"maps"
	"strconv"

	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/profile"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

// Query follows a subject across identity revisions, not a fixed target account.
type Query struct {
	Predicate   semantic.Predicate
	Key, Object string
}

// Tracker publishes an immutable pair of identity and event views together
// with the rules that consumed them. Each alias has a state. Only corroborated
// identities expose target (JSON evidence.Ref), value, complete and proof.
type Tracker struct {
	index     *profile.Index
	ontology  semantic.Ontology
	queries   map[string]Query
	groups    map[string]profile.Group
	fields    map[string]dependency.Fields
	graph     *dependency.Graph
	ruleCount int
}

func (t *Tracker) Graph() *dependency.Graph { return t.graph }

// Explain resolves the exact pair of views used by the graph. The returned
// decision owns its witnesses and can be edited without changing the tracker.
func (t *Tracker) Explain(alias string) (Decision, error) {
	q, ok := t.queries[alias]
	if !ok {
		return Decision{}, profile.ErrInvalidInput
	}
	return Lookup(t.index, t.ontology, q.Predicate, q.Key, q.Object)
}

// Report separates withdrawal of an attributed answer from a proof-only
// revision. Withdrawn maps aliases to superseded proofs if a target or truth
// changed or the identity became blocked. Apply it only with the new graph.
type Report struct {
	Profile      profile.Report
	Dependencies dependency.Report
	ChangedRoles map[semantic.Predicate]bool
	Rechecked    int
	Withdrawn    map[string]string
}

func Track(ctx context.Context, x *profile.Index, o semantic.Ontology, queries map[string]Query, rules ...dependency.Rule) (*Tracker, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(queries) == 0 || x.Scope().Name == "" {
		return nil, profile.ErrInvalidInput
	}
	t := &Tracker{index: x, ontology: o, queries: maps.Clone(queries), ruleCount: len(rules)}
	in, err := t.input(ctx, nil, &Report{})
	if err != nil {
		return nil, err
	}
	t.graph, err = dependency.Build(ctx, in, rules...)
	if err != nil {
		return nil, err
	}
	return t, nil
}

// Refresh accepts a new ontology and optionally a new event cut. A nil
// snapshot retains the old event index. Neither input mutates the old branch.
func (t *Tracker) Refresh(ctx context.Context, o semantic.Ontology, events *evidence.Snapshot) (*Tracker, Report, error) {
	if err := ctx.Err(); err != nil {
		return nil, Report{}, err
	}
	if o.Scope() != t.index.Scope() {
		return nil, Report{}, semantic.ErrCutMismatch
	}
	next := &Tracker{index: t.index, ontology: o, queries: t.queries, ruleCount: t.ruleCount}
	id := t.index.SnapshotID()
	r := Report{Profile: profile.Report{Before: id, After: id}}
	if events != nil && events.ID() != id {
		x, delta, err := t.index.Refresh(events)
		if err != nil {
			return nil, Report{}, err
		}
		next.index, r.Profile = x, delta
	}
	r.ChangedRoles = o.ChangedRoles(t.ontology)
	if next.index == t.index && len(r.ChangedRoles) == 0 {
		r.Dependencies = dependency.Report{Before: id, After: id, Reused: t.ruleCount}
		return t, r, nil
	}
	in, err := next.input(ctx, t, &r)
	if err != nil {
		return nil, Report{}, err
	}
	next.graph, r.Dependencies, err = t.graph.Refresh(ctx, in)
	if err != nil {
		return nil, Report{}, err
	}
	return next, r, nil
}

func (t *Tracker) input(ctx context.Context, prev *Tracker, r *Report) (dependency.Input, error) {
	if t.index.Scope() != t.ontology.Scope() {
		return dependency.Input{}, semantic.ErrCutMismatch
	}
	t.groups = make(map[string]profile.Group, len(t.queries))
	t.fields = make(map[string]dependency.Fields, len(t.queries))
	for alias, q := range t.queries {
		if err := ctx.Err(); err != nil {
			return dependency.Input{}, err
		}
		if prev != nil && !r.ChangedRoles[q.Predicate] {
			g, bound := prev.groups[alias]
			_, touched := r.Profile.Groups[g]
			if !bound || (!touched && !r.Profile.CoverageChanged) {
				if bound {
					t.groups[alias] = g
				}
				t.fields[alias] = prev.fields[alias]
				continue
			}
		}
		d, err := Lookup(t.index, t.ontology, q.Predicate, q.Key, q.Object)
		if err != nil {
			return dependency.Input{}, err
		}
		r.Rechecked++
		f := dependency.Fields{"state": []byte(d.Identity.State)}
		if d.Result != nil {
			target, err := json.Marshal(d.Identity.Evidence[0].Binding.Right)
			if err != nil {
				return dependency.Input{}, err
			}
			t.groups[alias] = d.Result.Group
			f["target"] = target
			f["value"] = []byte(d.Result.Value)
			f["complete"] = []byte(strconv.FormatBool(d.Result.Complete))
			f["proof"] = []byte(d.Proof)
		}
		t.fields[alias] = f
		if prev != nil && prev.fields[alias]["proof"] != nil {
			old := prev.fields[alias]
			if prev.groups[alias] == t.groups[alias] && string(old["value"]) == string(f["value"]) {
				continue
			}
			if r.Withdrawn == nil {
				r.Withdrawn = make(map[string]string)
			}
			r.Withdrawn[alias] = string(old["proof"])
		}
	}
	p := dependency.Projection{SnapshotID: t.index.SnapshotID(), Values: t.fields}
	return dependency.Input{Snapshot: t.index.Snapshot(), Projections: []dependency.Projection{p}}, nil
}
