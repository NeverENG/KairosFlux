// Package profile evaluates ordered subsequences over explicitly pinned event
// revisions. It is an experimental, in-process reference implementation.
package profile

import (
	"cmp"
	"errors"
	"fmt"
	"slices"

	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

// Version is the same record returned by kairosflux.Engine.GetVersion.
type Version = temporal.Version

// Reader needs exact point reads only. *kairosflux.Engine implements it.
type Reader interface {
	GetVersion(logical string, seq uint64) (Version, bool, error)
}

// Ref pins one event revision. A logical key identifies one event, not an entity.
type Ref struct {
	Key         string
	Seq         uint64
	PayloadHash string
}

// Pin binds a successful versioned write to the bytes supplied by the caller.
func Pin(key string, seq uint64, payload []byte) Ref {
	return Ref{Key: key, Seq: seq, PayloadHash: temporal.HashPayload(payload)}
}

// Group is a directed pair of opaque, source-qualified entity addresses.
// Object may be empty for single-entity projections.
type Group struct{ Subject, Object string }

// Event is the normalized view of a payload under a fixed definition.
// Order must disambiguate equal business times. An unknown consumes one slot.
type Event struct {
	Group   Group
	At      int64
	Order   uint64
	Kind    string
	Unknown bool
}

// Definition binds the source decoder, grouping and matching semantics.
// Change Revision whenever the mapping or the rule changes.
type Definition struct {
	Revision string
	Steps    []string
	Decode   func([]byte) (Event, error)
}

// Input declares one group and a half-open business window [From, Until).
// Complete is an upstream coverage assertion, never inferred from min/max.
type Input struct {
	Group       Group
	From, Until int64
	Complete    bool
	Refs        []Ref
}

// MaxSteps bounds the quadratic space needed to retain transition witnesses.
const MaxSteps = 16

var (
	ErrInvalidInput = errors.New("profile: invalid input")
	ErrEvidence     = errors.New("profile: unavailable or mismatched evidence")
	ErrCoverage     = errors.New("profile: incompatible or incomplete intervals")
)

type observation struct {
	event Event
	ref   Ref
}

// Plan owns immutable observations in business order, independent of SST layout.
type Plan struct {
	revision string
	steps    []string
	input    Input
	rows     []observation
}

// Load resolves each pin once. Fail closed on duplicate event identities,
// ambiguous order, wrong group, or stale evidence. Never substitute latest.
func Load(reader Reader, def Definition, in Input) (*Plan, error) {
	if reader == nil || def.Revision == "" || def.Decode == nil || len(def.Steps) == 0 || len(def.Steps) > MaxSteps || slices.Contains(def.Steps, "") || in.Group.Subject == "" || in.From >= in.Until {
		return nil, ErrInvalidInput
	}
	p := &Plan{revision: def.Revision, steps: slices.Clone(def.Steps), input: in, rows: make([]observation, len(in.Refs))}
	p.input.Refs = nil
	seen := make(map[string]bool, len(in.Refs))
	for i, r := range in.Refs {
		if r.Key == "" || r.Seq == 0 || r.PayloadHash == "" || seen[r.Key] {
			return nil, fmt.Errorf("%w: pin %d", ErrInvalidInput, i)
		}
		seen[r.Key] = true
		v, ok, err := reader.GetVersion(r.Key, r.Seq)
		if err != nil {
			return nil, fmt.Errorf("%w: pin %d: %w", ErrEvidence, i, err)
		}
		if !ok || v.LogicalKey != r.Key || v.Seq != r.Seq || v.PayloadHash() != r.PayloadHash || (v.PersistedHash != "" && v.PersistedHash != r.PayloadHash) {
			return nil, fmt.Errorf("%w: pin %d", ErrEvidence, i)
		}
		e, err := def.Decode(v.Payload)
		if err != nil {
			return nil, fmt.Errorf("%w: decode pin %d: %w", ErrInvalidInput, i, err)
		}
		if e.Group != in.Group || e.At < in.From || e.At >= in.Until || e.Unknown != (e.Kind == "") {
			return nil, fmt.Errorf("%w: event at pin %d", ErrInvalidInput, i)
		}
		p.rows[i] = observation{e, r}
	}
	slices.SortFunc(p.rows, func(a, b observation) int {
		if c := cmp.Compare(a.event.At, b.event.At); c != 0 {
			return c
		}
		return cmp.Compare(a.event.Order, b.event.Order)
	})
	for i := 1; i < len(p.rows); i++ {
		a, b := p.rows[i-1].event, p.rows[i].event
		if a.At == b.At && a.Order == b.Order {
			return nil, fmt.Errorf("%w: ambiguous business order", ErrInvalidInput)
		}
	}
	return p, nil
}

// Input returns the full evidence manifest in business order, including
// non-matching observations needed to check a negative result.
func (p *Plan) Input() Input {
	in := p.input
	in.Refs = make([]Ref, len(p.rows))
	for i, row := range p.rows {
		in.Refs[i] = row.ref
	}
	return in
}
