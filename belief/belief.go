// Package belief tests scoped universal hypotheses against immutable evidence.
// An operator judges a single case. The kernel owns sampling, provenance,
// counterexamples, revision tracking and the promotion policy.
package belief

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"unicode/utf8"

	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

var ErrInvalid = errors.New("belief: invalid hypothesis, program or evidence binding")

type Hypothesis struct {
	Domain             string // source whose keys define the population
	Operator, Revision string
	Parameters         []byte
}

// ID is independent of the snapshot. The same proposition can be challenged
// again after a correction without silently changing its meaning.
func (h Hypothesis) ID() string {
	b, _ := json.Marshal(h)
	return temporal.HashPayload(b)
}

type Verdict string

const (
	Supports    Verdict = "supports"
	Contradicts Verdict = "contradicts"
	Outside     Verdict = "outside" // antecedent is known to be false
	Unknown     Verdict = "unknown"
)

type State string

const (
	Inconclusive State = "inconclusive"
	Supported    State = "supported"
	Refuted      State = "refuted"
)

type Policy struct {
	MinDiscovery, MinValidation int
}

type Counts struct{ Supports, Contradicts, Outside, Unknown int }
type Verification struct {
	Discovery, Validation Counts
	Complete              bool
	State                 State
}

// ValidationKey assigns the same logical case to the same partition across
// sources and revisions. Roughly a quarter are reserved for validation.
func ValidationKey(key string) bool { return sha256.Sum256([]byte("kf:holdout:v1:" + key))[0] < 64 }

// Program is deterministic. Compile must validate the opaque parameters and
// return a case-local evaluator. Bump Revision when semantics change.
type Program struct {
	Operator, Revision string
	Compile            func([]byte) (Check, error)
}
type Check func(context.Context, *Case) (Verdict, error)

// Case supports aligned payloads and one indexed probe. Reads, even misses,
// become dependencies. The view must not escape the callback.
type Case struct {
	key     string
	view    *dependency.View
	missing bool
	index   *lookup
	bucket  string
	invalid bool
}

func (c *Case) Key() string { return c.key }
func (c *Case) Payload(source string) ([]byte, bool) {
	b, ok := c.view.Payload(source, c.key)
	if !ok {
		c.missing = true
	}
	return b, ok
}

type trial struct {
	Verdict Verdict
	Sources []string
	Bucket  string `json:",omitempty"`
}

type record struct {
	Snapshot, Parent string
	Hypothesis       Hypothesis
	Policy           Policy
	Trials           map[string]trial
}

// Belief is an immutable revision. The operator is supplied by trusted code,
// never deserialized from an agent's proposal.
type Belief struct {
	store    evidence.Archive
	snapshot *evidence.Snapshot
	program  Operator
	index    *lookup
	check    Check
	rec      record
	id       string
	result   Verification
	depth    int
	// Sorted verdict changes from the direct parent. nil means no delta
	// available (e.g. a checkpoint reopened without loading its parent).
	changed []string
	used    map[string]int
	// Derived implication index. Rebuilt from verified trials on Open,
	// and copied with the trials on the first change to a revision.
	unknown map[string]struct{}
}

func (b *Belief) ID() string                 { return b.id }
func (b *Belief) SnapshotID() string         { return b.rec.Snapshot }
func (b *Belief) ParentID() string           { return b.rec.Parent }
func (b *Belief) Verification() Verification { return b.result }
func (b *Belief) Hypothesis() Hypothesis {
	h := b.rec.Hypothesis
	h.Parameters = slices.Clone(h.Parameters)
	return h
}

// Witness includes every exact revision consumed, plus addresses of misses.
// Absence is relative to Snapshot and cannot be transferred to another cut.
type Witness struct {
	Snapshot, Key string
	Verdict       Verdict
	Validation    bool
	Pins          []evidence.Ref
	Missing       []string
	Match         *Match
}

// ReadSourceAt reports whether this trial attempted a direct read at
// (source, key), including a lookup that found no record. It consults the
// ledger only. Absent cases and indirect index matches return false.
// Use Explain for pinned versions and missing addresses.
func (b *Belief) ReadSourceAt(key, source string) bool {
	return b != nil && slices.Contains(b.rec.Trials[key].Sources, source)
}

func (b *Belief) Explain(key string) (Witness, bool) {
	t, ok := b.rec.Trials[key]
	if !ok {
		return Witness{}, false
	}
	w := Witness{Snapshot: b.rec.Snapshot, Key: key, Verdict: t.Verdict, Validation: ValidationKey(key)}
	sources := b.snapshot.Sources()
	for _, name := range t.Sources {
		if pin, found := sources[name].Lookup(key); found {
			w.Pins = append(w.Pins, pin)
		} else {
			w.Missing = append(w.Missing, name)
		}
	}
	if t.Bucket != "" {
		idx := b.index
		keys := idx.buckets[t.Bucket]
		w.Match = &Match{idx.spec.Source, t.Bucket, idx.exhaustive(), len(keys)}
		for _, k := range keys {
			pin, _ := sources[idx.spec.Source].Lookup(k)
			w.Pins = append(w.Pins, pin)
		}
	}
	return w, true
}

// Counterexamples returns a deterministic prefix, in key order.
func (b *Belief) Counterexamples(limit int) []Witness {
	if limit <= 0 {
		return nil
	}
	var keys []string
	for k, t := range b.rec.Trials {
		if t.Verdict == Contradicts {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	var result []Witness
	for _, k := range keys[:min(limit, len(keys))] {
		w, _ := b.Explain(k)
		result = append(result, w)
	}
	return result
}

func valid(s string) bool { return s != "" && utf8.ValidString(s) }
func compile(ctx context.Context, s *evidence.Snapshot, h Hypothesis, op Operator, policy Policy) (Check, *lookup, error) {
	if op == nil {
		return nil, nil, ErrInvalid
	}
	p, spec, err := op.bind(h)
	if err != nil {
		return nil, nil, err
	}
	if s == nil || s.ID() == "" || !valid(h.Domain) || !valid(h.Operator) || !valid(h.Revision) || h.Operator != p.Operator || h.Revision != p.Revision || p.Compile == nil || policy.MinDiscovery < 1 || policy.MinValidation < 1 {
		return nil, nil, ErrInvalid
	}
	if _, ok := s.Sources()[h.Domain]; !ok {
		return nil, nil, ErrInvalid
	}
	check, err := p.Compile(slices.Clone(h.Parameters))
	if err != nil {
		return nil, nil, err
	}
	if check == nil {
		return nil, nil, ErrInvalid
	}
	idx, err := buildIndex(ctx, s, spec)
	return check, idx, err
}

func Verify(ctx context.Context, a evidence.Archive, s *evidence.Snapshot, h Hypothesis, p Operator, policy Policy) (*Belief, error) {
	if a == nil {
		return nil, ErrInvalid
	}
	b, err := evaluateCut(ctx, s, h, p, policy)
	if err != nil {
		return nil, err
	}
	b.store = a
	return b.seal(ctx, Impact{})
}

// Keep the unsealed result private: previews cannot advance or publish it.
func evaluateCut(ctx context.Context, s *evidence.Snapshot, h Hypothesis, p Operator, policy Policy) (*Belief, error) {
	s = pinSnapshot(s)
	check, idx, err := compile(ctx, s, h, p, policy)
	if err != nil {
		return nil, err
	}
	h.Parameters = slices.Clone(h.Parameters)
	b := &Belief{index: idx, used: map[string]int{}, snapshot: s, program: p, check: check, rec: record{Snapshot: s.ID(), Hypothesis: h, Policy: policy, Trials: map[string]trial{}}}
	graph, err := dependency.Build(ctx, dependency.Input{Snapshot: s})
	if err != nil {
		return nil, err
	}
	for _, key := range s.Sources()[h.Domain].Keys() {
		if err := b.test(ctx, graph, key); err != nil {
			return nil, err
		}
	}
	b.index.wire(nil, b.rec.Trials, Impact{})
	return b, nil
}

func (b *Belief) test(ctx context.Context, g *dependency.Graph, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var t trial
	reads, err := g.Observe(func(v *dependency.View) error {
		c := Case{key: key, view: v, index: b.index}
		verdict, err := b.check(ctx, &c)
		if err != nil {
			return err
		}
		if c.invalid {
			return ErrInvalid
		}
		t.Bucket = c.bucket
		switch verdict {
		case Supports, Contradicts, Outside, Unknown:
		default:
			return ErrInvalid
		}
		if c.missing {
			verdict = Unknown
		}
		t.Verdict = verdict
		return nil
	})
	if err != nil {
		return fmt.Errorf("case %q: %w", key, err)
	}
	if len(reads) == 0 {
		return ErrInvalid
	}
	for _, r := range reads {
		t.Sources = append(t.Sources, r.Source)
	}
	if old, ok := b.rec.Trials[key]; ok {
		b.adjust(key, old, -1)
	}
	b.rec.Trials[key] = t
	b.adjust(key, t, 1)
	return nil
}

// VerdictChange is a case-level correction. An empty Before means the
// case entered the domain, an empty After means it left. Unknown means
// the case exists but cannot be decided from the available evidence.
type VerdictChange struct {
	Key           string
	Before, After Verdict
}

type Impact struct {
	Before, After             State
	Checked, Removed, Rebound []string
	Reused                    int
	// Changes is ordered by key, including when the overall state is
	// unchanged. Payload edits preserving the verdict are omitted.
	Changes []VerdictChange `json:",omitempty"`
}

// Advance follows a fixed proposition, including when its original support
// is withdrawn. The old branch and every old witness remain reproducible.
func (b *Belief) Advance(ctx context.Context, s *evidence.Snapshot) (*Belief, Impact, error) {
	if err := ctx.Err(); err != nil {
		return nil, Impact{}, err
	}
	s = pinSnapshot(s)
	d, err := b.snapshot.Diff(s)
	if err != nil {
		return nil, Impact{}, err
	}
	r := Impact{Before: b.result.State, After: b.result.State, Reused: len(b.rec.Trials)}
	if s.ID() == b.rec.Snapshot {
		return b, r, nil
	}
	next := *b
	next.snapshot = s
	next.rec.Snapshot = s.ID()
	next.rec.Parent = b.id
	next.depth = (b.depth + 1) % checkpointInterval
	next.used = maps.Clone(b.used)
	domain := b.rec.Hypothesis.Domain
	population := s.Sources()[domain]
	dirty := map[string]bool{}
	for _, change := range d.Changes {
		pin := change.Before
		if pin.Seq == 0 {
			pin = change.After
		}
		old := b.rec.Trials[pin.Key]
		if pin.Source != domain && !slices.Contains(old.Sources, pin.Source) {
			continue
		}
		dirty[pin.Key] = dirty[pin.Key] || change.Before.PayloadHash != change.After.PayloadHash
	}
	next.index, err = b.index.advance(ctx, s, d, dirty)
	if err != nil {
		return nil, Impact{}, err
	}
	graph, err := dependency.Build(ctx, dependency.Input{Snapshot: s})
	if err != nil {
		return nil, Impact{}, err
	}
	cloned := false
	for _, k := range slices.Sorted(maps.Keys(dirty)) {
		if dirty[k] && !cloned {
			next.rec.Trials = maps.Clone(b.rec.Trials)
			next.unknown = maps.Clone(b.unknown)
			cloned = true
		}
		if _, found := population.Lookup(k); !found {
			next.adjust(k, b.rec.Trials[k], -1)
			delete(next.rec.Trials, k)
			r.Removed = append(r.Removed, k)
		} else if dirty[k] {
			if err := next.test(ctx, graph, k); err != nil {
				return nil, Impact{}, err
			}
			r.Checked = append(r.Checked, k)
		} else {
			r.Rebound = append(r.Rebound, k)
			continue
		}
		before, after := b.rec.Trials[k].Verdict, next.rec.Trials[k].Verdict
		if before != after {
			r.Changes = append(r.Changes, VerdictChange{Key: k, Before: before, After: after})
		}
	}
	next.index.wire(b.rec.Trials, next.rec.Trials, r)
	updated, err := next.seal(ctx, r)
	if err != nil {
		return nil, Impact{}, err
	}
	r.Reused = len(next.rec.Trials) - len(r.Checked)
	r.After = updated.result.State
	return updated, r, nil
}

func (b *Belief) Policy() Policy { return b.rec.Policy }

// Compare compares alternative interpretations on an identical population.
// Changes from Outside or Unknown are kept distinct from actual refutations.
func (b *Belief) Compare(other *Belief) (Impact, error) {
	if b == nil || other == nil || b.SnapshotID() != other.SnapshotID() || b.rec.Hypothesis.Domain != other.rec.Hypothesis.Domain {
		return Impact{}, ErrInvalid
	}
	out := Impact{Before: b.result.State, After: other.result.State}
	for _, key := range b.snapshot.Sources()[b.rec.Hypothesis.Domain].Keys() {
		left, right := b.rec.Trials[key].Verdict, other.rec.Trials[key].Verdict
		if left != right {
			out.Changes = append(out.Changes, VerdictChange{Key: key, Before: left, After: right})
		}
	}
	return out, nil
}

func pinSnapshot(s *evidence.Snapshot) *evidence.Snapshot {
	if s == nil {
		return nil
	}
	pinned := *s
	return &pinned
}
