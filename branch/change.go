package branch

import (
	"bytes"
	"context"
	"maps"
	"slices"

	"github.com/ChronoBrew/KairosFlux/dependency"
)

// An Edit is an assignment or explicit tombstone. Empty bytes are a value.
type Edit struct {
	Key    string
	Value  []byte
	Delete bool
}

// Claim retains the reads used in the decision, including negative lookups.
type Claim struct {
	Value  []byte
	Delete bool
	Reads  []dependency.Read
}

type Change struct {
	Key           string
	Before, After *Claim
}

type Conflict struct {
	Key string
	// Side identifies the branch whose decision would lose its premise.
	// Empty Side and nil Premise denote a divergent write.
	Side                 string
	Premise              *dependency.Read
	Base, Target, Source *Claim
}

// Rewire exposes a changed dependency path, even when no output changed.
type Rewire struct {
	Rule          string
	Before, After []dependency.Read
}

// ChangeSet describes the source delta against Base and the simulated
// propagation relative to Target. No simulation is possible for divergent writes.
type ChangeSet struct {
	Base, Target, Source string
	Changes              []Change // incoming relative to Base
	Applied              []Change // candidate relative to Target
	Conflicts            []Conflict
	Impact               dependency.Report
	Combined             []dependency.Read
	Rewired              []Rewire
}

// Plan keeps publication data private. Mutating the displayed report cannot
// alter the evaluated candidate or bypass review.
type Plan struct {
	ChangeSet
	target          *Branch
	candidate       commit
	graph           *dependency.Graph
	blocked, review bool
}

func (p *Plan) Candidate() *dependency.Graph { return p.graph }

func (p *Plan) Apply(ctx context.Context) (*Branch, error) { return p.apply(ctx, false) }

// ApplyReviewed accepts new combined outputs. It never overrides conflicts.
func (p *Plan) ApplyReviewed(ctx context.Context) (*Branch, error) { return p.apply(ctx, true) }
func (p *Plan) apply(ctx context.Context, reviewed bool) (*Branch, error) {
	if err := p.checkPublication(reviewed); err != nil {
		return nil, err
	}
	return p.target.publish(ctx, p.candidate, p.graph)
}
func (p *Plan) checkPublication(reviewed bool) error {
	if p == nil || p.target == nil {
		return ErrInvalid
	}
	if p.blocked {
		return ErrConflict
	}
	if p.review && !reviewed {
		return ErrReview
	}
	return nil
}

func copyClaim(c map[string]Claim, k string) *Claim {
	item, ok := c[k]
	if !ok {
		return nil
	}
	item.Value = slices.Clone(item.Value)
	item.Reads = slices.Clone(item.Reads)
	return &item
}
func same(a, b map[string]Claim, key string) bool {
	x, ok := a[key]
	y, found := b[key]
	return ok == found && x.Delete == y.Delete && bytes.Equal(x.Value, y.Value) && slices.Equal(x.Reads, y.Reads)
}

func changes(base, source map[string]Claim) []Change {
	var out []Change
	// Deletion is a retained tombstone, so every edited key is in source.
	for _, k := range slices.Sorted(maps.Keys(source)) {
		if !same(base, source, k) {
			out = append(out, Change{k, copyClaim(base, k), copyClaim(source, k)})
		}
	}
	return out
}

// Edit traces one atomic decision. All assignments in the callback share its
// read set. Separate independent decisions to avoid unnecessary dependencies.
func (b *Branch) Edit(ctx context.Context, actor string, decide func(*dependency.View) ([]Edit, error)) (*Plan, error) {
	if !valid(actor) || decide == nil {
		return nil, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var edits []Edit
	reads, err := b.graph.Observe(func(v *dependency.View) error {
		var err error
		edits, err = decide(v)
		return err
	})
	if err != nil {
		return nil, err
	}
	next := maps.Clone(b.tip.Claims)
	written := map[string]bool{}
	for _, e := range edits {
		if !valid(e.Key) || written[e.Key] || e.Delete && e.Value != nil {
			return nil, ErrInvalid
		}
		written[e.Key] = true
		next[e.Key] = Claim{Value: slices.Clone(e.Value), Delete: e.Delete, Reads: reads}
	}
	delta := changes(b.tip.Claims, next)
	if len(delta) == 0 {
		return nil, ErrInvalid
	}
	p := &Plan{ChangeSet: ChangeSet{Base: b.id, Target: b.id, Changes: delta}, target: b,
		candidate: commit{Basis: b.tip.Basis, Actor: actor, Parents: []string{b.id}, Claims: next}}
	if err := p.simulate(ctx); err != nil {
		return nil, err
	}
	p.check(b, written)
	return p, nil
}

func (p *Plan) simulate(ctx context.Context) error {
	b := p.target
	graph, r, err := b.graph.Refresh(ctx, b.input(p.candidate.Claims))
	if err != nil {
		return err
	}
	p.graph, p.Impact = graph, r
	p.Applied = changes(b.tip.Claims, p.candidate.Claims)
	for _, step := range r.Steps {
		before, after := b.graph.Reads(step.Rule), graph.Reads(step.Rule)
		if !slices.Equal(before, after) {
			p.Rewired = append(p.Rewired, Rewire{step.Rule, before, after})
		}
	}
	return nil
}

func differs(x []byte, xok bool, y []byte, yok bool) bool { return xok != yok || !bytes.Equal(x, y) }

// check compares observable premises of retained decisions against the
// simulated graph. Fixed evidence and read-only projections cannot change.
func (p *Plan) check(side *Branch, rewritten map[string]bool) {
	for _, k := range slices.Sorted(maps.Keys(side.tip.Claims)) {
		if rewritten[k] || !same(side.tip.Claims, p.candidate.Claims, k) {
			continue
		}
		for _, r := range side.tip.Claims[k].Reads {
			var x, y []byte
			var ok, found bool
			switch {
			case r.Kind == dependency.Projected && r.Source == Space:
				x, ok = side.Get(r.Key)
				c, exists := p.candidate.Claims[r.Key]
				y, found = c.Value, exists && !c.Delete
			case r.Kind == dependency.Output:
				x, ok = side.graph.Get(r.Source, r.Key)
				y, found = p.graph.Get(r.Source, r.Key)
			default:
				continue
			}
			if differs(x, ok, y, found) {
				p.blocked = true
				p.Conflicts = append(p.Conflicts, Conflict{Key: k, Side: side.name, Premise: &r})
			}
		}
	}
}
