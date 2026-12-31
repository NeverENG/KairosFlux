package branch

import "context"

// ForkPlan pairs a new name with a decision staged on a shared parent.
type ForkPlan struct {
	Name string
	Plan *Plan
}

// PublishForks checks all plans and existing names before publishing any
// candidate. Each name is created directly at its final commit by a separate
// CAS. This is not an atomic batch. On a write error the returned prefix
// contains confirmed publications. Retry with reuseExact to finish a partial
// batch. No existing head is moved, even if it points at the parent.
func (b *Branch) PublishForks(ctx context.Context, forks []ForkPlan, reuseExact bool) ([]*Branch, error) {
	if b == nil || len(forks) == 0 {
		return nil, ErrInvalid
	}
	names := map[string]bool{}
	for _, f := range forks {
		if !valid(f.Name) || f.Name == b.name || names[f.Name] || f.Plan == nil || f.Plan.target != b {
			return nil, ErrInvalid
		}
		names[f.Name] = true
		if err := f.Plan.checkPublication(false); err != nil {
			return nil, err
		}
	}
	candidates := make([]*Branch, len(forks))
	for i, f := range forks {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		c, err := b.seal(ctx, f.Plan.candidate, f.Plan.graph)
		if err != nil {
			return nil, err
		}
		c.name, c.seq = f.Name, 0
		if _, err := c.existingFork(reuseExact); err != nil {
			return nil, err
		}
		candidates[i] = c
	}
	for i, c := range candidates {
		published, err := c.move(ctx)
		if err == ErrStale && reuseExact {
			// A concurrent identical publication is also a successful retry.
			published, err = c.existingFork(true)
			if err == nil && published == nil {
				err = ErrStale
			}
		}
		if err != nil {
			return candidates[:i:i], err
		}
		candidates[i] = published
	}
	return candidates, nil
}

func (b *Branch) existingFork(reuseExact bool) (*Branch, error) {
	key := head(b.name)
	v, found, err := b.store.CurrentVersion(key)
	if err != nil || !found {
		return nil, err
	}
	if !reuseExact || v.Seq == 0 || v.LogicalKey != key || string(v.Payload) != b.id {
		return nil, ErrStale
	}
	copy := *b
	copy.seq = v.Seq
	return &copy, nil
}
