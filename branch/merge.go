package branch

import (
	"context"
	"maps"

	"github.com/ChronoBrew/KairosFlux/dependency"
)

type Choice uint8

const (
	KeepTarget Choice = iota + 1
	TakeSource
)

// Preview pins both inputs. It makes no writes, even on a successful merge.
// Publication later compares the target generation, not just its content.
func (b *Branch) Preview(ctx context.Context, source *Branch, actor string) (*Plan, error) {
	return b.PreviewWith(ctx, source, actor, nil)
}

// PreviewWith resolves divergent writes only. Re-run the entire simulation
// and validate every retained premise, including the selected claim's reads.
func (b *Branch) PreviewWith(ctx context.Context, source *Branch, actor string, choices map[string]Choice) (*Plan, error) {
	if source == nil || !valid(actor) || source.name == b.name || source.tip.Basis != b.tip.Basis {
		return nil, ErrInvalid
	}
	baseID, base, err := b.mergeBase(ctx, source.id)
	if err != nil {
		return nil, err
	}
	if baseID == source.id {
		return nil, ErrAlreadyMerged
	}
	delta := changes(base.Claims, source.tip.Claims)
	next := maps.Clone(b.tip.Claims)
	p := &Plan{target: b, ChangeSet: ChangeSet{Base: baseID, Source: source.id, Target: b.id, Changes: delta},
		candidate: commit{Basis: b.tip.Basis, Actor: actor, Parents: []string{b.id, source.id}, Claims: next}}
	used := 0
	for _, change := range delta {
		k := change.Key
		if !same(base.Claims, b.tip.Claims, k) && !same(b.tip.Claims, source.tip.Claims, k) {
			choice, ok := choices[k]
			if !ok {
				p.blocked = true
				p.Conflicts = append(p.Conflicts, Conflict{Key: k, Base: copyClaim(base.Claims, k), Target: copyClaim(b.tip.Claims, k), Source: copyClaim(source.tip.Claims, k)})
				continue
			}
			used++
			switch choice {
			case KeepTarget:
				continue
			case TakeSource:
			default:
				return nil, ErrInvalid
			}
		}
		next[k] = source.tip.Claims[k]
	}
	if used != len(choices) {
		return nil, ErrInvalid
	}
	if p.blocked {
		return p, nil
	}
	if err := p.simulate(ctx); err != nil {
		return nil, err
	}
	p.check(b, nil)
	p.check(source, nil)
	// Changed already means different from target. A second comparison finds
	// results neither parent observed, including appearance/disappearance.
	for _, step := range p.Impact.Steps {
		for _, key := range step.Changed {
			a, ok := p.graph.Get(step.Rule, key)
			other, found := source.graph.Get(step.Rule, key)
			if differs(a, ok, other, found) {
				p.review = true
				p.Combined = append(p.Combined, dependency.Read{Kind: dependency.Output, Source: step.Rule, Key: key})
			}
		}
	}
	return p, nil
}

// Select the unique maximal common ancestor. Criss-cross histories with
// multiple best bases require explicit reconciliation, never a clock tie-break.
func (b *Branch) mergeBase(ctx context.Context, source string) (string, commit, error) {
	all := map[string]commit{}
	reach := map[string]uint8{}
	for side, start := range []string{b.id, source} {
		bit := uint8(1 << side)
		stack := []string{start}
		for len(stack) > 0 {
			if err := ctx.Err(); err != nil {
				return "", commit{}, err
			}
			id := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			if reach[id]&bit != 0 {
				continue
			}
			c, known := all[id]
			if !known {
				if err := load(b.store, "commit", id, &c); err != nil {
					return "", commit{}, err
				}
				if c.Basis != b.tip.Basis {
					return "", commit{}, ErrBase
				}
				all[id] = c
			}
			reach[id] |= bit
			stack = append(stack, c.Parents...)
		}
	}
	common := map[string]bool{}
	for id, mask := range reach {
		if mask == 3 {
			common[id] = true
		}
	}
	for id, mask := range reach {
		if mask == 3 {
			for _, parent := range all[id].Parents {
				delete(common, parent)
			}
		}
	}
	if len(common) != 1 {
		return "", commit{}, ErrBase
	}
	for id := range common {
		c := all[id]
		if err := c.loadState(b.store); err != nil {
			return "", commit{}, err
		}
		return id, c, nil
	}
	return "", commit{}, ErrBase
}
