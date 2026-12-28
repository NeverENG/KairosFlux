package attribution

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"unicode/utf8"

	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/profile"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

// Roster opts a feed into append-only membership. Revision binds the alias
// function and rule implementation. Each member gets one deterministic rule.
type Roster struct {
	Audience Audience
	Revision string
	Eval     func(context.Context, string, *dependency.View) (dependency.Fields, error)
}

func (r Roster) contract() string {
	raw, _ := json.Marshal(struct {
		Role             semantic.Predicate
		Object, Revision string
		Limit            int
	}{r.Audience.Role, r.Audience.Object, r.Revision, r.Audience.Limit})
	return temporal.HashPayload(raw)
}

func (r Roster) rules(queries map[string]Query) ([]dependency.Rule, error) {
	if r.Eval == nil || r.Revision == "" || !utf8.ValidString(r.Revision) {
		return nil, profile.ErrInvalidInput
	}
	rules := make([]dependency.Rule, 0, len(queries))
	for _, alias := range slices.Sorted(maps.Keys(queries)) {
		rules = append(rules, dependency.Rule{ID: alias, Revision: r.Revision, Eval: func(ctx context.Context, v *dependency.View) (dependency.Fields, error) {
			return r.Eval(ctx, alias, v)
		}})
	}
	return rules, nil
}

func (r Roster) Track(ctx context.Context, x *profile.Index, o semantic.Ontology) (*Tracker, error) {
	q, err := r.Audience.Queries(ctx, o)
	if err != nil {
		return nil, err
	}
	rules, err := r.rules(q)
	if err != nil {
		return nil, err
	}
	t, err := Track(ctx, x, o, q, rules...)
	if err != nil {
		return nil, err
	}
	// Only descendants of this exact seed may join the same feed.
	t.roster = r.contract()
	t.root = temporal.HashPayload([]byte(o.SnapshotID() + t.contractID()))
	return t, nil
}

func (t *Tracker) includes(prev *Tracker) bool {
	for alias, old := range prev.queries {
		if t.queries[alias] != old {
			return false
		}
	}
	return true
}

// Dictionary growth is a structural transition. Recompile every rule, but
// retain the event index and only decode changes in the event cut.
func (t *Tracker) grow(ctx context.Context, r Roster, o semantic.Ontology, events *evidence.Snapshot) (*Tracker, Report, error) {
	if t.roster != r.contract() || t.root == "" {
		return nil, Report{}, ErrFeed
	}
	x := t.index
	id := x.SnapshotID()
	report := Report{Profile: profile.Report{Before: id, After: id}, ChangedRoles: o.ChangedRoles(t.ontology)}
	if id != events.ID() {
		var err error
		x, report.Profile, err = x.Refresh(events)
		if err != nil {
			return nil, Report{}, err
		}
	}
	next, err := r.Track(ctx, x, o)
	if err != nil {
		return nil, Report{}, err
	}
	if !next.includes(t) {
		return nil, Report{}, ErrFeed
	}
	next.root, next.parent = t.root, t.ontology.SnapshotID()
	report.Rechecked = len(next.queries)
	report.Dependencies = dependency.Report{Before: id, After: x.SnapshotID()}
	for _, alias := range slices.Sorted(maps.Keys(next.queries)) {
		report.Dependencies.Steps = append(report.Dependencies.Steps, dependency.Step{Rule: alias})
		target, _ := next.graph.Projected(alias, "target")
		value, _ := next.graph.Projected(alias, "value")
		report.checkWithdrawal(t.graph, alias, target, value)
	}
	return next, report, nil
}
