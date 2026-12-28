package dependency

import (
	"bytes"
	"context"
	"hash/maphash"
	"maps"
	"slices"

	"github.com/ChronoBrew/KairosFlux/evidence"
)

// ProjectionDelta replaces entire aliases. A nil Fields deletes that alias,
// an empty Fields retains it with no fields. Omitted aliases are certified
// unchanged by the caller. Before and After refer to evidence snapshot IDs.
type ProjectionDelta struct {
	Before, After string
	Replace       map[string]Fields
}

// The directory is immutable after publication. A patch copies each touched
// bucket once. Checkpoints still encode the original flat map, independent of
// bucket count and of the process-local hash seed.
type projections []map[string]Fields

var projectionSeed = maphash.MakeSeed()

func newProjections(size int) projections {
	n := 1
	// Beyond 16K aliases, grow more slowly: a patch copies both the
	// directory and each touched bucket. Bound a million-key bucket to
	// roughly 500 aliases without making small graphs pay for a wide root.
	for n < 2048 && (n < 256 && n*64 < size || n*512 < size) {
		n *= 2
	}
	return make(projections, n)
}

func (p projections) bucket(id string) int {
	if len(p) == 1 {
		return 0
	}
	return int(maphash.String(projectionSeed, id) & uint64(len(p)-1))
}
func (p projections) get(id string) Fields { return p[p.bucket(id)][id] }

func (p projections) flat() map[string]Fields {
	all := map[string]Fields{}
	for _, bucket := range p {
		maps.Copy(all, bucket)
	}
	return all
}

// Projected returns a caller-owned copy of one input field. Inside rules use
// View.Projected so that reads, including missing fields, become dependencies.
func (g *Graph) Projected(alias, key string) ([]byte, bool) {
	return field(g.facts.external.get(alias), key)
}

// SameProjection compares one complete external input without exposing
// or copying its immutable values. Missing and empty aliases differ.
func (g *Graph) SameProjection(other *Graph, alias string) bool {
	a, b := g.facts.external.get(alias), other.facts.external.get(alias)
	return (a == nil) == (b == nil) && maps.EqualFunc(a, b, bytes.Equal)
}

// Apply advances the receiver's branch with a sparse projection update.
// Use Refresh when the producer cannot certify that omitted aliases survived.
// Multiple identity revisions can share one event snapshot. Always apply
// the update to the graph from which the producer computed it.
func (g *Graph) Apply(ctx context.Context, next *evidence.Snapshot, d ProjectionDelta) (*Graph, Report, error) {
	if err := ctx.Err(); err != nil {
		return nil, Report{}, err
	}
	if g == nil || next == nil || next.ID() == "" || d.Before != g.SnapshotID() || d.After != next.ID() {
		return nil, Report{}, ErrInvalid
	}
	f := facts{snapshot: next, cuts: next.Sources(), external: slices.Clone(g.facts.external)}
	copied := make([]bool, len(f.external))
	for id, fields := range d.Replace {
		if err := ctx.Err(); err != nil {
			return nil, Report{}, err
		}
		if !valid(id) {
			return nil, Report{}, ErrInvalid
		}
		i := f.external.bucket(id)
		if !copied[i] {
			f.external[i] = maps.Clone(f.external[i])
			copied[i] = true
		}
		if fields == nil {
			delete(f.external[i], id)
			continue
		}
		if err := f.external.put(id, fields); err != nil {
			return nil, Report{}, err
		}
	}
	return g.propagate(ctx, f, &d)
}

func (p projections) put(id string, fields Fields) error {
	frozen, err := freeze(fields)
	if err != nil {
		return err
	}
	i := p.bucket(id)
	if p[i] == nil {
		p[i] = map[string]Fields{}
	}
	p[i][id] = frozen
	return nil
}
