package profile

import (
	"fmt"
	"maps"
	"slices"

	"github.com/ChronoBrew/KairosFlux/evidence"
)

// Index binds one deterministic definition to a snapshot. Each group has
// independent summaries. Refresh produces a new index, preserving the old one.
type Index struct {
	snapshot *evidence.Snapshot
	def      Definition
	size     int
	complete bool
	events   map[Ref]Event
	groups   map[Group]*projection
}

type projection struct {
	plan   *Plan
	blocks []Summary
	result Result
}

// Impact distinguishes invalidation of a proof from a change in its answer.
// Counts refer to the new interval, so removed rows do not count as rebuilt.
type Impact struct {
	ProofInvalidated, ValueChanged, WitnessChanged bool
	ReusedRows, RebuiltRows                        int
}

type Report struct {
	Before, After   string
	Delta           evidence.Delta
	Decoded         int
	CoverageChanged bool
	Groups          map[Group]Impact
}

// Build projects the scope's entire business interval. Decode must depend
// only on the supplied payload and remain fixed for the lifetime of the index.
func Build(s *evidence.Snapshot, def Definition, blockSize int) (*Index, error) {
	if s == nil || s.ID() == "" || !def.valid() || blockSize <= 0 {
		return nil, ErrInvalidInput
	}
	def.Steps = slices.Clone(def.Steps)
	base := &Index{def: def, size: blockSize}
	index, _, err := base.project(s, Report{After: s.ID()})
	return index, err
}

func (x *Index) SnapshotID() string { return x.snapshot.ID() }

// Result includes the empty group's answer under the current coverage.
func (x *Index) Result(g Group) Result {
	if p := x.groups[g]; p != nil {
		r := p.result
		r.Certain = slices.Clone(r.Certain)
		r.Possible = slices.Clone(r.Possible)
		return r
	}
	return x.plan(g).explain(transition{})
}

func (x *Index) plan(g Group) *Plan {
	w := x.snapshot.Scope()
	return &Plan{revision: x.def.Revision, steps: x.def.Steps, input: Input{Group: g, From: w.From, Until: w.Until, Complete: x.complete}}
}

// Refresh reports touched groups in either snapshot. A change in aggregate
// coverage also applies to absent groups, available through Result.
func (x *Index) Refresh(next *evidence.Snapshot) (*Index, Report, error) {
	d, err := x.snapshot.Diff(next)
	if err != nil {
		return nil, Report{}, err
	}
	return x.project(next, Report{Before: x.snapshot.ID(), After: next.ID(), Delta: d})
}

func (x *Index) project(s *evidence.Snapshot, r Report) (*Index, Report, error) {
	y := &Index{snapshot: s, def: x.def, size: x.size, complete: s.Complete(), events: x.events, groups: x.groups}
	r.CoverageChanged = x.complete != y.complete
	if x.snapshot != nil && !r.CoverageChanged && len(r.Delta.Changes) == 0 {
		return y, r, nil
	}
	w := s.Scope()
	inside := func(e Event) bool { return e.At >= w.From && e.At < w.Until }
	// A touched group starts with only its new rows. Retain the surviving rows
	// from its previous plan below, without enumerating unrelated events.
	touched := make(map[Group][]observation)
	add := func(pin Ref, previous Ref) error {
		e, known := x.events[previous]
		if !known || previous.PayloadHash != pin.PayloadHash {
			data, err := s.Resolve(pin)
			if err != nil {
				return err
			}
			e, err = x.def.Decode(data)
			if err != nil {
				return fmt.Errorf("%w: %s/%s: %w", ErrInvalidInput, pin.Source, pin.Key, err)
			}
			if e.Group.Subject == "" || e.Unknown != (e.Kind == "") {
				return ErrInvalidInput
			}
			r.Decoded++
		}
		y.events[pin] = e
		if inside(e) {
			touched[e.Group] = append(touched[e.Group], observation{e, pin})
		}
		return nil
	}
	if x.snapshot == nil {
		y.events = map[Ref]Event{}
		y.groups = map[Group]*projection{}
		for _, cut := range s.Cuts() {
			for _, pin := range cut.Refs {
				if err := add(pin, Ref{}); err != nil {
					return nil, Report{}, err
				}
			}
		}
	} else {
		y.groups = maps.Clone(x.groups)
		if len(r.Delta.Changes) > 0 {
			y.events = maps.Clone(x.events)
		}
		for _, c := range r.Delta.Changes {
			if old, ok := x.events[c.Before]; ok {
				delete(y.events, c.Before)
				if inside(old) {
					if _, seen := touched[old.Group]; !seen {
						touched[old.Group] = nil
					}
				}
			}
			if c.After.Seq != 0 {
				if err := add(c.After, c.Before); err != nil {
					return nil, Report{}, err
				}
			}
		}
	}
	r.Groups = make(map[Group]Impact)
	if r.CoverageChanged {
		for g, old := range x.groups {
			if _, changed := touched[g]; changed {
				continue
			}
			// No action changed. Only the final interpretation depends on coverage.
			p := *old
			plan := *old.plan
			plan.input.Complete = y.complete
			p.plan = &plan
			p.blocks = slices.Clone(old.blocks)
			for i := range p.blocks {
				p.blocks[i].plan = p.plan
			}
			p.result.Complete = y.complete
			p.result.Value = truth(len(y.def.Steps), len(p.result.Certain), len(p.result.Possible), y.complete)
			y.groups[g] = &p
			r.Groups[g] = Impact{ReusedRows: len(plan.rows)}
		}
	}
	for g, rows := range touched {
		old := x.groups[g]
		if old != nil {
			for _, row := range old.plan.rows {
				if _, live := y.events[row.ref]; live {
					rows = append(rows, row)
				}
			}
		}
		if len(rows) == 0 {
			delete(y.groups, g)
			r.Groups[g] = Impact{}
			continue
		}
		p := &projection{plan: y.plan(g)}
		p.plan.rows = rows
		if _, err := p.plan.ordered(); err != nil {
			return nil, Report{}, err
		}
		impact, err := p.reduce(old, x.size)
		if err != nil {
			return nil, Report{}, err
		}
		y.groups[g] = p
		r.Groups[g] = impact
	}
	if x.snapshot == nil {
		return y, r, nil
	}
	for g := range r.Groups {
		a, b := x.Result(g), y.Result(g)
		i := r.Groups[g]
		i.ValueChanged = a.Value != b.Value
		i.WitnessChanged = !slices.Equal(a.Certain, b.Certain) || !slices.Equal(a.Possible, b.Possible)
		// A positive existential proof survives insertions and unrelated edits.
		// Negative and uncertain answers depend on the entire interval.
		i.ProofInvalidated = a.Value != True
		if a.Value == True {
			for _, m := range a.Certain {
				if _, ok := y.events[m.Ref]; !ok {
					i.ProofInvalidated = true
					break
				}
			}
		}
		r.Groups[g] = i
	}
	return y, r, nil
}

// reduce anchors blocks by their first logical event, not by a fixed rank.
// Equal action streams have identical transitions for every entry state.
// Witness ranks are translated, then resolved against the NEW evidence.
func (p *projection) reduce(old *projection, size int) (Impact, error) {
	type anchor struct{ source, key string }
	key := func(r Ref) anchor { return anchor{r.Source, r.Key} }
	anchors := make(map[anchor]Summary)
	if old != nil {
		for _, b := range old.blocks {
			anchors[key(b.plan.rows[b.from].ref)] = b
		}
	}
	plan := p.plan
	total, err := plan.Summarize(0, 0)
	if err != nil {
		return Impact{}, err
	}
	var impact Impact
	appendBlock := func(b Summary) error {
		p.blocks = append(p.blocks, b)
		var err error
		total, err = total.Then(b)
		return err
	}
	gap := 0
	build := func(end int) error {
		for gap < end {
			n := min(size, end-gap)
			b, err := plan.Summarize(gap, gap+n)
			if err != nil {
				return err
			}
			if err := appendBlock(b); err != nil {
				return err
			}
			impact.RebuiltRows += n
			gap += n
		}
		return nil
	}
	for pos := 0; pos < len(plan.rows); {
		b, ok := anchors[key(plan.rows[pos].ref)]
		if !ok || !b.sameActions(plan, pos) {
			pos++
			continue
		}
		if err := build(pos); err != nil {
			return Impact{}, err
		}
		if err := appendBlock(b.rebind(plan, pos)); err != nil {
			return Impact{}, err
		}
		impact.ReusedRows += b.until - b.from
		pos += b.until - b.from
		gap = pos
	}
	if err := build(len(plan.rows)); err != nil {
		return Impact{}, err
	}
	p.result, err = total.Result()
	return impact, err
}

func (b Summary) sameActions(p *Plan, start int) bool {
	if b.until-b.from > len(p.rows)-start {
		return false
	}
	for i, row := range b.plan.rows[b.from:b.until] {
		e := p.rows[start+i].event
		if e.Kind != row.event.Kind || e.Unknown != row.event.Unknown {
			return false
		}
	}
	return true
}

func (b Summary) rebind(p *Plan, start int) Summary {
	shift := start - b.from
	b.plan = p
	if shift == 0 {
		return b
	}
	b.from, b.until = start, b.until+shift
	move := func(a path) path {
		out := slices.Clone(a)
		for i := range out {
			out[i] += shift
		}
		return out
	}
	b.exits = slices.Clone(b.exits)
	for i, t := range b.exits {
		b.exits[i] = transition{move(t.certain), move(t.possible)}
	}
	return b
}

// Scope identifies the selection contract and business window of the index.
func (x *Index) Scope() evidence.Scope {
	if x == nil || x.snapshot == nil {
		return evidence.Scope{}
	}
	return x.snapshot.Scope()
}

// Snapshot returns the immutable event cut used to build this index.
func (x *Index) Snapshot() *evidence.Snapshot { return x.snapshot }
