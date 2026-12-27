// Package dependency maintains a snapshot-bound graph of deterministic rules.
// Reads made during evaluation are the dependencies of that particular result.
package dependency

import (
	"fmt"
	"slices"
	"strings"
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
	external map[string]Fields
	cuts     map[string]evidence.Cut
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
	f := facts{in.Snapshot, map[string]Fields{}, map[string]evidence.Cut{}}
	for _, c := range in.Snapshot.Cuts() {
		f.cuts[c.Name] = c
	}
	for _, p := range in.Projections {
		if p.SnapshotID != in.Snapshot.ID() {
			return facts{}, fmt.Errorf("%w: stale projection", ErrInvalid)
		}
		for id, fields := range p.Values {
			if !valid(id) || f.external[id] != nil {
				return facts{}, ErrInvalid
			}
			frozen, err := freeze(fields)
			if err != nil {
				return facts{}, err
			}
			f.external[id] = frozen
		}
	}
	return f, nil
}

// View is borrowed only for the duration of a rule. All returned values are
// owned by the caller. A missing key in a known source is a tracked input.
type View struct {
	g     *Graph
	index int
	reads map[Read]bool
	err   error
}

func (v *View) cut(kind, source, key string) evidence.Cut {
	c, ok := v.g.facts.cuts[source]
	if !ok || ((kind == Content || kind == Version) && !valid(key)) {
		v.err = fmt.Errorf("%w: source %q key %q", ErrInvalid, source, key)
	}
	v.reads[Read{kind, source, key}] = true
	return c
}

func (v *View) lookup(kind, source, key string) (evidence.Ref, bool) {
	c := v.cut(kind, source, key)
	i, ok := slices.BinarySearchFunc(c.Refs, key, func(r evidence.Ref, k string) int { return strings.Compare(r.Key, k) })
	if !ok {
		return evidence.Ref{}, false
	}
	return c.Refs[i], true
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
func (v *View) Complete(source string) bool                 { return v.cut(Coverage, source, "").Complete }
func (v *View) Position(source string) string               { return v.cut(Cursor, source, "").Position }

// Keys observes additions and retractions, independent of existing values.
func (v *View) Keys(source string) []string {
	c := v.cut(Membership, source, "")
	out := make([]string, len(c.Refs))
	for i, p := range c.Refs {
		out[i] = p.Key
	}
	return out
}

func field(f Fields, name string) ([]byte, bool) { b, ok := f[name]; return slices.Clone(b), ok }

func (v *View) Projected(id, name string) ([]byte, bool) {
	if !valid(id) || !valid(name) {
		v.err = ErrInvalid
	}
	v.reads[Read{Projected, id, name}] = true
	return field(v.g.facts.external[id], name)
}

// Get may only read earlier rules. Forward references and cycles abort the batch.
func (v *View) Get(id, name string) ([]byte, bool) {
	j, ok := v.g.order[id]
	if !ok || j >= v.index || !valid(name) {
		v.err = fmt.Errorf("%w: unavailable predecessor %q", ErrInvalid, id)
		return nil, false
	}
	v.reads[Read{Output, id, name}] = true
	return field(v.g.nodes[j].Values, name)
}
