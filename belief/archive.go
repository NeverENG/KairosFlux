package belief

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"slices"

	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/immutable"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

const prefix = "kf:belief:v1:"

// Every 32nd revision is a full checkpoint. Its parent remains accessible
// for provenance, but materializing a revision never needs an unbounded walk.
const checkpointInterval = 32

type frame struct {
	record
	Depth   int
	Removed []string
}

func (b *Belief) seal(ctx context.Context, impact Impact) (*Belief, error) {
	b.decide()
	if b.rec.Parent != "" {
		// Keep a private key list. Callers may modify the returned Impact.
		b.changed = make([]string, len(impact.Changes))
		for i, c := range impact.Changes {
			b.changed[i] = c.Key
		}
	}
	f := frame{record: b.rec, Depth: b.depth}
	if f.Depth != 0 {
		f.Removed = impact.Removed
		f.Trials = make(map[string]trial, len(impact.Checked))
		for _, key := range impact.Checked {
			f.Trials[key] = b.rec.Trials[key]
		}
	}
	raw, err := json.Marshal(f)
	if err != nil {
		return nil, err
	}
	b.id = temporal.HashPayload(raw)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := immutable.Put(b.store, prefix+b.id, b.id, raw, "belief"); err != nil {
		return nil, err
	}
	return b, nil
}

func digest(id string) bool {
	if len(id) != 64 {
		return false
	}
	_, err := hex.DecodeString(id)
	return err == nil
}

// Open reconstructs counts from archived case verdicts and the pinned
// snapshot. It validates the program revision without executing case checks.
func Open(ctx context.Context, a evidence.Archive, id string, p Operator) (*Belief, error) {
	return OpenOn(ctx, a, id, nil, p)
}

// OpenOn shares one already-verified snapshot across multiple hypotheses.
// With a nil snapshot it loads the pinned cut from the archive.
func OpenOn(ctx context.Context, a evidence.Archive, id string, s *evidence.Snapshot, p Operator) (*Belief, error) {
	s = pinSnapshot(s)
	return openPinned(ctx, a, id, p, func(pin string) (*evidence.Snapshot, error) {
		if s == nil {
			return evidence.Open(ctx, a, pin)
		}
		return s, nil
	})
}

func openPinned(ctx context.Context, a evidence.Archive, id string, p Operator, resolve func(string) (*evidence.Snapshot, error)) (*Belief, error) {
	if a == nil || !digest(id) {
		return nil, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r, depth, changed, err := materialize(ctx, a, id)
	if err != nil {
		return nil, err
	}
	s, err := resolve(r.Snapshot)
	if err != nil {
		return nil, err
	}
	if s == nil || s.ID() != r.Snapshot {
		return nil, ErrInvalid
	}
	check, idx, err := compile(ctx, s, r.Hypothesis, p, r.Policy)
	if err != nil {
		return nil, err
	}
	b := &Belief{index: idx, depth: depth, changed: changed, id: id, store: a, snapshot: s, rec: r, program: p, check: check}
	b.index.wire(nil, b.rec.Trials, Impact{})
	if err := b.recount(ctx); err != nil {
		return nil, err
	}
	return b, nil
}

// Previous follows a verified lineage. A policy or proposition change
// starts a different study.
func (b *Belief) Previous(ctx context.Context) (*Belief, bool, error) {
	return b.PreviousOn(ctx, nil)
}

// PreviousOn reads the parent judgment from b's archive using the immutable
// evidence of an already opened parent on another lineage. A different cut
// fails verification. With a nil peer, open the evidence from b's archive.
func (b *Belief) PreviousOn(ctx context.Context, peer *Belief) (*Belief, bool, error) {
	if b == nil || b.ID() == "" {
		return nil, false, ErrInvalid
	}
	if peer == nil {
		return b.previous(ctx, func(id string) (*evidence.Snapshot, error) { return evidence.Open(ctx, b.store, id) })
	}
	if peer.snapshot == nil || peer.ID() == "" {
		return nil, false, ErrInvalid
	}
	cut := pinSnapshot(peer.snapshot)
	return b.previous(ctx, func(string) (*evidence.Snapshot, error) { return cut, nil })
}

func (b *Belief) previous(ctx context.Context, resolve func(string) (*evidence.Snapshot, error)) (*Belief, bool, error) {
	if b.rec.Parent == "" {
		return nil, false, nil
	}
	parent, err := openPinned(ctx, b.store, b.rec.Parent, b.program, resolve)
	if err != nil {
		return nil, false, err
	}
	if parent.rec.Hypothesis.ID() != b.rec.Hypothesis.ID() || parent.rec.Policy != b.rec.Policy || parent.snapshot.Scope() != b.snapshot.Scope() {
		return nil, false, ErrInvalid
	}
	return parent, true, nil
}

// Read only ledger frames, never historical payloads. The final snapshot
// supplies the exact source versions for all unchanged verdicts.
func materialize(ctx context.Context, a evidence.Reader, id string) (record, int, []string, error) {
	var chain []frame
	for {
		if err := ctx.Err(); err != nil {
			return record{}, 0, nil, err
		}
		raw, err := immutable.ReadView(a, prefix+id, 1, id)
		if err != nil {
			return record{}, 0, nil, err
		}
		var f frame
		if json.Unmarshal(raw, &f) != nil || f.Trials == nil || f.Depth < 0 || f.Depth >= checkpointInterval || f.Parent != "" && !digest(f.Parent) {
			return record{}, 0, nil, ErrInvalid
		}
		if len(chain) > 0 {
			child := chain[len(chain)-1]
			if child.Depth != f.Depth+1 || child.Policy != f.Policy || child.Hypothesis.ID() != f.Hypothesis.ID() {
				return record{}, 0, nil, ErrInvalid
			}
		}
		chain = append(chain, f)
		if f.Depth == 0 {
			if len(f.Removed) > 0 {
				return record{}, 0, nil, ErrInvalid
			}
			break
		}
		if f.Parent == "" {
			return record{}, 0, nil, ErrInvalid
		}
		id = f.Parent
	}
	trials := chain[len(chain)-1].Trials
	var changed []string
	if len(chain) > 1 {
		changed = make([]string, 0, len(chain[0].Removed))
	}
	for i := len(chain) - 2; i >= 0; i-- {
		for _, k := range chain[i].Removed {
			if _, ok := trials[k]; !ok {
				return record{}, 0, nil, ErrInvalid
			}
			if _, alsoAdded := chain[i].Trials[k]; alsoAdded {
				return record{}, 0, nil, ErrInvalid
			}
			if i == 0 {
				changed = append(changed, k)
			}
			delete(trials, k)
		}
		for k, t := range chain[i].Trials {
			if i == 0 && trials[k].Verdict != t.Verdict {
				changed = append(changed, k)
			}
			trials[k] = t
		}
	}
	r := chain[0].record
	r.Trials = trials
	slices.Sort(changed)
	return r, chain[0].Depth, changed, nil
}
