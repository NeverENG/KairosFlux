package belief

import (
	"context"
	"encoding/hex"
	"encoding/json"

	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/immutable"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

const prefix = "kf:belief:v1:"

// Interpret the ledger under open-world semantics. A single observed
// counterexample survives gaps elsewhere; no amount of missing data proves
// the proposition. The two minimums are counts, never probabilities.
func (b *Belief) interpret(ctx context.Context) error {
	views := b.snapshot.Sources()
	domain := views[b.rec.Hypothesis.Domain]
	keys := domain.Keys()
	if len(keys) != len(b.rec.Trials) {
		return ErrInvalid
	}
	v := Verification{Complete: domain.Complete(), State: Inconclusive}
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return err
		}
		t := b.rec.Trials[key]
		if len(t.Sources) == 0 {
			return ErrInvalid
		}
		for i, name := range t.Sources {
			source, ok := views[name]
			if !ok || i > 0 && name <= t.Sources[i-1] {
				return ErrInvalid
			}
			if _, found := source.Lookup(key); !found && t.Verdict != Unknown {
				return ErrInvalid
			}
			v.Complete = v.Complete && source.Complete()
		}
		counts := &v.Discovery
		if ValidationKey(key) {
			counts = &v.Validation
		}
		switch t.Verdict {
		case Contradicts:
			counts.Contradicts++
		case Supports:
			counts.Supports++
		case Outside:
			counts.Outside++
		case Unknown:
			counts.Unknown++
		default:
			return ErrInvalid
		}
	}
	policy := b.rec.Policy
	switch {
	case v.Discovery.Contradicts+v.Validation.Contradicts > 0:
		v.State = Refuted
	case v.Complete && v.Discovery.Unknown+v.Validation.Unknown == 0 && v.Discovery.Supports >= policy.MinDiscovery && v.Validation.Supports >= policy.MinValidation:
		v.State = Supported
	}
	b.result = v
	return nil
}

func (b *Belief) seal(ctx context.Context) (*Belief, error) {
	if err := b.interpret(ctx); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(b.rec)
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
func Open(ctx context.Context, a evidence.Archive, id string, p Program) (*Belief, error) {
	if a == nil || !digest(id) {
		return nil, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	raw, err := immutable.Read(a, prefix+id, 1, id)
	if err != nil {
		return nil, err
	}
	var r record
	if json.Unmarshal(raw, &r) != nil || r.Trials == nil || r.Parent != "" && !digest(r.Parent) {
		return nil, ErrInvalid
	}
	s, err := evidence.Open(ctx, a, r.Snapshot)
	if err != nil {
		return nil, err
	}
	check, err := compile(s, r.Hypothesis, p, r.Policy)
	if err != nil {
		return nil, err
	}
	b := &Belief{id: id, store: a, snapshot: s, rec: r, program: p, check: check}
	if err := b.interpret(ctx); err != nil {
		return nil, err
	}
	return b, nil
}

// Previous follows a verified lineage. A policy or proposition change
// starts a different study.
func (b *Belief) Previous(ctx context.Context) (*Belief, bool, error) {
	if b.rec.Parent == "" {
		return nil, false, nil
	}
	parent, err := Open(ctx, b.store, b.rec.Parent, b.program)
	if err != nil {
		return nil, false, err
	}
	if parent.rec.Hypothesis.ID() != b.rec.Hypothesis.ID() || parent.rec.Policy != b.rec.Policy || parent.snapshot.Scope() != b.snapshot.Scope() {
		return nil, false, ErrInvalid
	}
	return parent, true, nil
}
