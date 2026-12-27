package attribution

import (
	"bytes"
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
	routes    map[profile.Group][]string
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
	t, in, err := prepare(ctx, x, o, queries, len(rules))
	if err != nil {
		return nil, err
	}
	t.graph, err = dependency.Build(ctx, in, rules...)
	if err != nil {
		return nil, err
	}
	return t, nil
}

// Ontology returns the pinned identity view, for event-only updates
// or a new investigation starting at exactly the restored studies.
func (t *Tracker) Ontology() semantic.Ontology { return t.ontology }

func prepare(ctx context.Context, x *profile.Index, o semantic.Ontology, queries map[string]Query, ruleCount int) (*Tracker, dependency.Input, error) {
	if err := ctx.Err(); err != nil {
		return nil, dependency.Input{}, err
	}
	if len(queries) == 0 || x.Scope().Name == "" {
		return nil, dependency.Input{}, profile.ErrInvalidInput
	}
	t := &Tracker{index: x, ontology: o, queries: maps.Clone(queries), ruleCount: ruleCount}
	if x.Scope() != o.Scope() {
		return nil, dependency.Input{}, semantic.ErrCutMismatch
	}
	values, err := t.project(ctx, nil, &Report{})
	if err != nil {
		return nil, dependency.Input{}, err
	}
	in := dependency.Input{Snapshot: x.Snapshot(), Projections: []dependency.Projection{{SnapshotID: x.SnapshotID(), Values: values}}}
	return t, in, nil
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
	values, err := next.project(ctx, t, &r)
	if err != nil {
		return nil, Report{}, err
	}
	delta := dependency.ProjectionDelta{Before: id, After: next.index.SnapshotID(), Replace: values}
	next.graph, r.Dependencies, err = t.graph.Apply(ctx, next.index.Snapshot(), delta)
	if err != nil {
		return nil, Report{}, err
	}
	return next, r, nil
}

// Every group embeds its predicate and target revision. Only identity changes
// can move a subscription. An event edit can use the previous routing table
// directly, even for a group with no live events.
func (t *Tracker) project(ctx context.Context, prev *Tracker, r *Report) (map[string]dependency.Fields, error) {
	values := make(map[string]dependency.Fields)
	evaluate := func(alias string, bind bool) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		d, err := t.Explain(alias)
		if err != nil {
			return err
		}
		r.Rechecked++
		f, err := projectDecision(d)
		if err != nil {
			return err
		}
		values[alias] = f
		if bind && d.Result != nil {
			g := d.Result.Group
			t.routes[g] = append(t.routes[g], alias)
		}
		if prev != nil {
			r.checkWithdrawal(prev.graph, alias, f)
		}
		return nil
	}

	if prev == nil || len(r.ChangedRoles) > 0 {
		t.routes = make(map[profile.Group][]string)
		for alias, q := range t.queries {
			if prev == nil || r.ChangedRoles[q.Predicate] {
				if err := evaluate(alias, true); err != nil {
					return nil, err
				}
			}
		}
		if prev == nil {
			return values, nil
		}
		for g, aliases := range prev.routes {
			if !r.ChangedRoles[t.queries[aliases[0]].Predicate] {
				t.routes[g] = aliases
			}
		}
	} else {
		t.routes = prev.routes
	}

	revisit := func(g profile.Group) error {
		for _, alias := range t.routes[g] {
			if values[alias] == nil {
				if err := evaluate(alias, false); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if r.Profile.CoverageChanged {
		for g := range t.routes {
			if err := revisit(g); err != nil {
				return nil, err
			}
		}
	} else {
		for g := range r.Profile.Groups {
			if err := revisit(g); err != nil {
				return nil, err
			}
		}
	}
	return values, nil
}

func projectDecision(d Decision) (dependency.Fields, error) {
	f := dependency.Fields{"state": []byte(d.Identity.State)}
	if d.Result == nil {
		return f, nil
	}
	target, err := json.Marshal(d.Identity.Evidence[0].Binding.Right)
	if err != nil {
		return nil, err
	}
	f["target"] = target
	f["value"] = []byte(d.Result.Value)
	f["complete"] = []byte(strconv.FormatBool(d.Result.Complete))
	f["proof"] = []byte(d.Proof)
	return f, nil
}

func (r *Report) checkWithdrawal(prev *dependency.Graph, alias string, fields dependency.Fields) {
	proof, ok := prev.Projected(alias, "proof")
	if !ok {
		return
	}
	oldTarget, _ := prev.Projected(alias, "target")
	oldValue, _ := prev.Projected(alias, "value")
	if bytes.Equal(oldTarget, fields["target"]) && bytes.Equal(oldValue, fields["value"]) {
		return
	}
	if r.Withdrawn == nil {
		r.Withdrawn = make(map[string]string)
	}
	r.Withdrawn[alias] = string(proof)
}
