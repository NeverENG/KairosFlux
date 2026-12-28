package dependency

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"slices"

	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/immutable"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

const prefix = "kf:dependency:v1:"

type signature struct{ ID, Revision string }
type checkpoint struct {
	Snapshot, Projections string
	Rules                 []signature
	Nodes                 []node
}

func (g *Graph) ruleSignatures() []signature {
	var rules []signature
	for _, r := range g.rules {
		rules = append(rules, signature{r.ID, r.Revision})
	}
	return rules
}

// RuleSetID binds ordered rule IDs and revisions independently of their inputs.
func (g *Graph) RuleSetID() string {
	raw, _ := json.Marshal(g.ruleSignatures())
	return temporal.HashPayload(raw)
}

func (g *Graph) signature() checkpoint {
	// External field names are UTF-8 and values are bytes. encoding/json sorts
	// map keys, so map iteration order cannot affect the binding.
	raw, _ := json.Marshal(g.facts.external.flat())
	return checkpoint{Snapshot: g.SnapshotID(), Projections: temporal.HashPayload(raw), Rules: g.ruleSignatures()}
}

// Save seals the output bytes and the exact read set that produced them.
// Only forward edges are persisted. The subscriber map is a derived index.
func (g *Graph) Save(ctx context.Context, a evidence.Archive) (string, error) {
	if g == nil || a == nil || g.facts.snapshot == nil {
		return "", ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	c := g.signature()
	// v1 stores one flat array in rule order, including [] for zero rules.
	c.Nodes = make([]node, 0, len(g.rules))
	for _, block := range g.nodes {
		for _, page := range block {
			c.Nodes = append(c.Nodes, page...)
		}
	}
	raw, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	id := temporal.HashPayload(raw)
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := immutable.Put(a, prefix+id, id, raw, "dependency"); err != nil {
		return "", err
	}
	return id, nil
}

func (g *Graph) validRead(i int, r Read) bool {
	_, source := g.facts.cuts[r.Source]
	switch r.Kind {
	case Content, Version:
		return source && valid(r.Key)
	case Coverage, Cursor, Membership:
		return source && r.Key == ""
	case Projected:
		return valid(r.Source) && valid(r.Key)
	case Output:
		j, ok := g.order[r.Source]
		return ok && j < i && valid(r.Key)
	}
	return false
}

// Restore never calls Eval. The caller supplies the original snapshot,
// projection values and ordered rule definitions of the same revisions.
func Restore(ctx context.Context, a evidence.Reader, id string, in Input, rules ...Rule) (*Graph, error) {
	if a == nil || len(id) != 64 {
		return nil, ErrInvalid
	}
	if _, err := hex.DecodeString(id); err != nil {
		return nil, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	g, err := prepare(in, rules)
	if err != nil {
		return nil, err
	}
	raw, err := immutable.ReadView(a, prefix+id, 1, id)
	if err != nil {
		return nil, err
	}
	var c checkpoint
	want := g.signature()
	if json.Unmarshal(raw, &c) != nil || c.Snapshot != want.Snapshot || c.Projections != want.Projections || !slices.Equal(c.Rules, want.Rules) || len(c.Nodes) != len(rules) {
		return nil, ErrInvalid
	}
	for i, n := range c.Nodes {
		g.nodes.set(i, n)
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if n.Values == nil {
			return nil, ErrInvalid
		}
		for name, value := range n.Values {
			if !valid(name) || value == nil {
				return nil, ErrInvalid
			}
		}
		for j, r := range n.Reads {
			if !g.validRead(i, r) || j > 0 && compare(n.Reads[j-1], r) >= 0 {
				return nil, ErrInvalid
			}
			g.subscribers.add(r, i)
		}
	}
	return g, nil
}
