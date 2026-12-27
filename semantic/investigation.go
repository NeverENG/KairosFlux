package semantic

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"

	"github.com/ChronoBrew/KairosFlux/belief"
)

// Question may omit Role and Target to explore all known outgoing roles.
type Question struct {
	Source, Key, Role string
	Target            Family
}

type Action string

const (
	Reuse     Action = "reuse"
	Revise    Action = "revise"
	Challenge Action = "challenge"
	Explore   Action = "explore"
)

type Step struct {
	Capability
	Action Action
}

type Investigation struct {
	before, current Ontology
	question        Question
	goals           []Predicate
	steps           []Step
	providers       map[slot]Provider
}

func (i Investigation) Steps() []Step { return slices.Clone(i.steps) }

type Attempt struct {
	Step
	Deferred bool
	Err      error
}
type Conclusion struct {
	Predicate
	Before, After Identity
}
type Report struct {
	Ontology    Ontology
	Attempts    []Attempt
	Conclusions []Conclusion
}

var ErrNoCapability = errors.New("semantic: no applicable role or capability")

// Plan uses only metadata and the pinned subject. A changed offer retires its
// old version before the first call, even when the call budget is zero.
func (o Ontology) Plan(ctx context.Context, q Question, providers ...Provider) (Investigation, error) {
	if err := ctx.Err(); err != nil {
		return Investigation{}, err
	}
	if o.base == nil || !valid(q.Source) || !valid(q.Key) || (q.Target != (Family{}) && (!valid(q.Target.Source) || !valid(q.Target.Template))) {
		return Investigation{}, belief.ErrInvalid
	}
	view := o.base.Sources()[q.Source]
	pin, ok := view.Lookup(q.Key)
	if !ok || !view.Complete() {
		return Investigation{}, ErrUnverified
	}
	data, err := o.base.Resolve(pin)
	if err != nil {
		return Investigation{}, err
	}
	left, _, err := o.model.decode(q.Source, q.Key, data)
	if err != nil {
		return Investigation{}, err
	}
	matches := func(p Predicate) bool {
		return p.Left == left && (q.Role == "" || p.Role == q.Role) && (q.Target == (Family{}) || q.Target == p.Right)
	}
	i := Investigation{before: o, current: o, question: q, providers: map[slot]Provider{}}
	i.current.entries = maps.Clone(o.entries)
	for _, p := range providers {
		if !matches(p.Predicate()) {
			continue
		}
		if p.Ask == nil || !o.accepts(p.Capability) {
			return Investigation{}, ErrCutMismatch
		}
		k := slot{p.Predicate(), p.Domain}
		if _, ok := i.providers[k]; ok {
			return Investigation{}, ErrRedundant
		}
		i.providers[k] = p
		if o.entries[k].cap != p.Capability {
			i.current.entries[k] = observation{cap: p.Capability}
		}
	}
	for _, k := range i.current.ordered() {
		if !matches(k.Predicate) {
			continue
		}
		if len(i.goals) == 0 || i.goals[len(i.goals)-1] != k.Predicate {
			i.goals = append(i.goals, k.Predicate)
		}
		e := i.current.entries[k]
		action := Explore
		switch {
		case e.path != nil:
			action = Reuse
		case o.entries[k].path != nil:
			action = Revise
		case len(i.current.Lookup(k.Predicate, q.Key).Evidence) > 0:
			action = Challenge
		}
		i.steps = append(i.steps, Step{e.cap, action})
	}
	if len(i.goals) == 0 {
		return Investigation{}, ErrNoCapability
	}
	priority := map[Action]int{Reuse: 0, Revise: 1, Challenge: 2, Explore: 3}
	slices.SortStableFunc(i.steps, func(a, b Step) int { return cmp.Compare(priority[a.Action], priority[b.Action]) })
	return i, nil
}

// Run spends at most budget inquiry calls. Failed observations stay missing;
// another source can still reveal a contradiction. Never vote past a conflict.
func (i Investigation) Run(ctx context.Context, budget int) (Report, error) {
	if budget < 0 || i.current.base == nil {
		return Report{}, belief.ErrInvalid
	}
	r := Report{Ontology: i.current}
	for _, step := range i.steps {
		if err := ctx.Err(); err != nil {
			return Report{}, err
		}
		a := Attempt{Step: step}
		p := step.Predicate()
		peer, ok := i.providers[slot{p, step.Domain}]
		current := r.Ontology.Lookup(p, i.question.Key)
		switch {
		case step.Action == Reuse:
		case !ok:
			a.Err = ErrNoCapability
		case budget == 0 || current.State == Conflicting:
			a.Deferred = true
		default:
			if a.Action == Explore && len(current.Evidence) > 0 {
				a.Action = Challenge
			}
			budget--
			study, err := peer.Ask(ctx, step.Inquiry)
			if err == nil {
				r.Ontology, err = r.Ontology.observe(ctx, step.Capability, study)
			}
			a.Err = err
		}
		r.Attempts = append(r.Attempts, a)
	}
	if err := ctx.Err(); err != nil {
		return Report{}, err
	}
	for _, p := range i.goals {
		r.Conclusions = append(r.Conclusions, Conclusion{p, i.before.Lookup(p, i.question.Key), r.Ontology.Lookup(p, i.question.Key)})
	}
	return r, nil
}
