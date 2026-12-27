// Package dependency maintains a snapshot-bound graph of deterministic rules.
// Reads made during evaluation are the dependencies of that particular result.
package dependency

import (
	"fmt"
	"slices"
	"unicode/utf8"

	"github.com/ChronoBrew/KairosFlux/evidence"
)

// Fields distinguishes a missing field from a present, empty byte string.
type Fields map[string][]byte

// Projection publishes named fields computed against exactly one snapshot.
type Projection struct {
	SnapshotID string
	Values     map[string]Fields
}

type Input struct {
	Snapshot    *evidence.Snapshot
	Projections []Projection
}

// Read identifies a fact, including negative lookups, or a derived field.
type Read struct {
	Kind, Source, Key string
}

const (
	Content    = "content"
	Version    = "version"
	Membership = "membership"
	Coverage   = "coverage"
	Cursor     = "cursor"
	Projected  = "projection"
	Output     = "output"
)

type facts struct {
	snapshot *evidence.Snapshot
	external projections
	cuts     map[string]evidence.SourceView
}

func valid(s string) bool { return s != "" && utf8.ValidString(s) }

func freeze(fields Fields) (Fields, error) {
	out := make(Fields, len(fields))
	for k, v := range fields {
		if !valid(k) {
			return nil, ErrInvalid
		}
		out[k] = append([]byte{}, v...)
	}
	return out, nil
}

func bind(in Input) (facts, error) {
	if in.Snapshot == nil || in.Snapshot.ID() == "" {
		return facts{}, ErrInvalid
	}
	n := 0
	for _, p := range in.Projections {
		n += len(p.Values)
	}
	f := facts{in.Snapshot, newProjections(n), in.Snapshot.Sources()}
	for _, p := range in.Projections {
		if p.SnapshotID != in.Snapshot.ID() {
			return facts{}, fmt.Errorf("%w: stale projection", ErrInvalid)
		}
		for id, fields := range p.Values {
			if !valid(id) || f.external.get(id) != nil {
				return facts{}, ErrInvalid
			}
			if err := f.external.put(id, fields); err != nil {
				return facts{}, err
			}
		}
	}
	return f, nil
}

// View is borrowed only for the duration of a rule. All returned values are
// owned by the caller. A missing key in a known source is a tracked input.
type View struct {
	g     *Graph
	index int
	reads []Read
	seen  map[Read]struct{}
	err   error
}

// Keep small traces in the slice that will become the immutable node's
// read set. Only wide rules need a separate index for repeated lookups.
func (v *View) record(r Read) {
	const linearLimit = 8
	if v.seen == nil {
		if slices.Contains(v.reads, r) {
			return
		}
		if len(v.reads) < linearLimit {
			v.reads = append(v.reads, r)
			return
		}
		v.seen = make(map[Read]struct{}, linearLimit+1)
		for _, prev := range v.reads {
			v.seen[prev] = struct{}{}
		}
	} else if _, ok := v.seen[r]; ok {
		return
	}
	v.seen[r] = struct{}{}
	v.reads = append(v.reads, r)
}

func (v *View) sortedReads() []Read {
	slices.SortFunc(v.reads, compare)
	return v.reads
}

func (v *View) cut(kind, source, key string) evidence.SourceView {
	c, ok := v.g.facts.cuts[source]
	if !ok || ((kind == Content || kind == Version) && !valid(key)) {
		v.err = fmt.Errorf("%w: source %q key %q", ErrInvalid, source, key)
	}
	v.record(Read{kind, source, key})
	return c
}

func (v *View) lookup(kind, source, key string) (evidence.Ref, bool) {
	return v.cut(kind, source, key).Lookup(key)
}

// Payload ignores reissues of identical bytes. Pin observes the full identity.
func (v *View) Payload(source, key string) ([]byte, bool) {
	r, ok := v.lookup(Content, source, key)
	if !ok {
		return nil, false
	}
	b, err := v.g.facts.snapshot.Resolve(r)
	if err != nil {
		v.err = err
		return nil, false
	}
	if b == nil {
		b = []byte{}
	}
	return b, true
}
func (v *View) Pin(source, key string) (evidence.Ref, bool) { return v.lookup(Version, source, key) }
func (v *View) Complete(source string) bool                 { return v.cut(Coverage, source, "").Complete() }
func (v *View) Position(source string) string               { return v.cut(Cursor, source, "").Position() }

// Keys observes additions and retractions, independent of existing values.
func (v *View) Keys(source string) []string {
	return v.cut(Membership, source, "").Keys()
}

func field(f Fields, name string) ([]byte, bool) { b, ok := f[name]; return slices.Clone(b), ok }

func (v *View) Projected(id, name string) ([]byte, bool) {
	if !valid(id) || !valid(name) {
		v.err = ErrInvalid
	}
	v.record(Read{Projected, id, name})
	return v.g.Projected(id, name)
}

// Get may only read earlier rules. Forward references and cycles abort the batch.
func (v *View) Get(id, name string) ([]byte, bool) {
	j, ok := v.g.order[id]
	if !ok || j >= v.index || !valid(name) {
		v.err = fmt.Errorf("%w: unavailable predecessor %q", ErrInvalid, id)
		return nil, false
	}
	v.record(Read{Output, id, name})
	return field(v.g.nodes.at(j).Values, name)
}

// Observe traces a one-shot decision against this immutable graph. The
// callback may inspect all rule outputs without registering another rule.
func (g *Graph) Observe(fn func(*View) error) ([]Read, error) {
	if g == nil || fn == nil {
		return nil, ErrInvalid
	}
	v := &View{g: g, index: len(g.rules)}
	if err := fn(v); err != nil {
		return nil, err
	}
	if v.err != nil {
		return nil, v.err
	}
	return v.sortedReads(), nil
}
