package belief

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"

	"github.com/ChronoBrew/KairosFlux/branch"
	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

// Receipt identifies the archived verification, not a free-form agent assertion.
type Receipt struct {
	Snapshot, Hypothesis, Revision, Proof string
	State                                 State
}

// evidenceKeys chooses one sufficient counterexample for a refutation.
// All other states depend on the population, including non-matching cases.
func (b *Belief) evidenceKeys() []string {
	if b.result.State == Refuted {
		var first string
		for key, t := range b.rec.Trials {
			if t.Verdict == Contradicts && (first == "" || key < first) {
				first = key
			}
		}
		return []string{first}
	}
	return b.snapshot.Sources()[b.rec.Hypothesis.Domain].Keys()
}

// visitProof keeps the fingerprint and branch reads on the same dependency set.
func (b *Belief) visitProof(visit func(source, key string), probe func(Match)) {
	for _, k := range b.evidenceKeys() {
		sources := b.rec.Trials[k].Sources
		if !slices.Contains(sources, b.rec.Hypothesis.Domain) {
			visit(b.rec.Hypothesis.Domain, k)
		}
		for _, name := range sources {
			visit(name, k)
		}
		if token := b.rec.Trials[k].Bucket; token != "" {
			idx := b.index
			keys := idx.buckets[token]
			probe(Match{idx.spec.Source, token, idx.exhaustive(), len(keys)})
			for _, key := range keys {
				visit(idx.spec.Source, key)
			}
		}
	}
}

// Receipt separates proof identity from snapshot and lineage identity.
// The typed, length-delimited JSON stream contains only validated values.
func (b *Belief) Receipt() Receipt {
	h := sha256.New()
	enc := json.NewEncoder(h)
	_ = enc.Encode("kf:belief:proof:v1")
	_ = enc.Encode(b.rec.Hypothesis.ID())
	_ = enc.Encode(b.snapshot.Scope())
	_ = enc.Encode(b.result.State)
	if b.result.State != Refuted {
		_ = enc.Encode(b.rec.Policy)
		_ = enc.Encode(b.result)
	}
	sources := b.snapshot.Sources()
	b.visitProof(func(name, key string) {
		pin, ok := sources[name].Lookup(key)
		if !ok {
			pin = evidence.Ref{Source: name, Key: key}
		}
		_ = enc.Encode(pin)
	}, func(m Match) { _ = enc.Encode(m) })
	return Receipt{b.SnapshotID(), b.rec.Hypothesis.ID(), b.ID(), hex.EncodeToString(h.Sum(nil)), b.result.State}
}

// Project lets downstream rules observe a conclusion separately from the
// counts, currently sufficient proof, and full historical revision.
func (b *Belief) Project(alias string) dependency.Projection {
	r := b.Receipt()
	counts, _ := json.Marshal(b.result)
	return dependency.Projection{SnapshotID: r.Snapshot, Values: map[string]dependency.Fields{
		alias: {"state": []byte(r.State), "verification": counts, "proof": []byte(r.Proof), "revision": []byte(r.Revision), "hypothesis": []byte(r.Hypothesis)},
	}}
}

// Stage prepares a branch edit without advancing its head. Both sides must
// use the same trusted archive and exactly the same evidence snapshot.
func (b *Belief) Stage(ctx context.Context, target *branch.Branch, actor, key string) (*branch.Plan, error) {
	return b.StageWithContext(ctx, target, actor, key, nil)
}

// StageWithContext keeps optional replay metadata in the same claim as the
// receipt. Readers must validate metadata against the archived hypothesis.
func (b *Belief) StageWithContext(ctx context.Context, target *branch.Branch, actor, key string, metadata json.RawMessage) (*branch.Plan, error) {
	if target == nil || target.Graph().SnapshotID() != b.SnapshotID() {
		return nil, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	data, err := b.claimValue(metadata)
	if err != nil {
		return nil, err
	}
	return target.Edit(ctx, actor, func(v *dependency.View) ([]branch.Edit, error) {
		b.observeProof(v)
		return []branch.Edit{{Key: key, Value: data}}, ctx.Err()
	})
}

func (b *Belief) claimValue(metadata json.RawMessage) ([]byte, error) {
	return json.Marshal(struct {
		Receipt
		Context json.RawMessage `json:",omitempty"`
	}{b.Receipt(), metadata})
}

func (b *Belief) observeProof(v *dependency.View) {
	if b.result.State != Refuted {
		v.Keys(b.rec.Hypothesis.Domain)
		v.Complete(b.rec.Hypothesis.Domain)
	}
	trackedIndex := false
	b.visitProof(func(source, key string) {
		v.Pin(source, key)
		if b.result.State != Refuted {
			v.Complete(source)
		}
	}, func(m Match) {
		if !trackedIndex {
			v.Keys(m.Source)
			v.Complete(m.Source)
			trackedIndex = true
		}
	})
}

// CheckPortableClaim rejects additional branch-local premises that a
// standalone replay on another evidence cut cannot reproduce.
func (b *Belief) CheckPortableClaim(ctx context.Context, head *branch.Branch, key string, metadata json.RawMessage) error {
	if b == nil || head == nil || head.Graph() == nil || head.Graph().SnapshotID() != b.SnapshotID() {
		return ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	claim := head.Claim(key)
	if claim == nil || claim.Delete {
		return ErrInvalid
	}
	data, err := b.claimValue(metadata)
	if err != nil {
		return err
	}
	reads, err := head.Graph().Observe(func(v *dependency.View) error { b.observeProof(v); return ctx.Err() })
	if err != nil {
		return err
	}
	if !bytes.Equal(data, claim.Value) || !slices.Equal(reads, claim.Reads) {
		return branch.ErrConflict
	}
	return nil
}

// FromBranch checks the archived result before trusting any branch claim.
func FromBranch(ctx context.Context, a evidence.Archive, head *branch.Branch, key string, p Operator) (*Belief, error) {
	if head == nil {
		return nil, ErrInvalid
	}
	raw, ok := head.Get(key)
	var r Receipt
	if !ok || json.Unmarshal(raw, &r) != nil || r.Snapshot != head.Graph().SnapshotID() {
		return nil, ErrInvalid
	}
	b, err := Open(ctx, a, r.Revision, p)
	if err != nil {
		return nil, err
	}
	if b.Receipt() != r {
		return nil, errors.Join(ErrInvalid, evidence.ErrEvidence)
	}
	return b, nil
}
