package attribution

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/profile"
)

// Journal must expose only committed heads, retain all unacknowledged
// versions, and serialize conditional appends on each logical key.
type Journal interface {
	evidence.Archive
	CurrentVersion(string) (evidence.Version, bool, error)
}

// Feed is one ordered subscription. Use a distinct name for each tenant,
// branch and rule contract. All readers need access to both pinned cuts.
type Feed struct {
	Store Journal
	Name  string
}

var ErrFeed = errors.New("attribution: inconsistent subscription history")

type publication struct {
	Contract, Previous, Checkpoint string
	Base                           string `json:",omitempty"`
}

func (f Feed) key() string {
	return "kf:attribution-feed:v1:" + temporal.HashPayload([]byte(f.Name))
}

func (f Feed) current(ctx context.Context, key string) (evidence.Version, error) {
	if err := ctx.Err(); err != nil {
		return evidence.Version{}, err
	}
	if f.Store == nil || f.Name == "" || !utf8.ValidString(f.Name) {
		return evidence.Version{}, profile.ErrInvalidInput
	}
	v, ok, err := f.Store.CurrentVersion(key)
	if err != nil || !ok {
		return evidence.Version{}, err
	}
	if v.Seq == 0 || !validRecord(key, v.Seq, v) {
		return evidence.Version{}, ErrFeed
	}
	return v, nil
}

func validRecord(key string, seq uint64, v evidence.Version) bool {
	return v.LogicalKey == key && v.Seq == seq && v.PersistedHash == v.PayloadHash()
}

func unpack(v evidence.Version) (publication, error) {
	var p publication
	if json.Unmarshal(v.Payload, &p) != nil || len(p.Contract) != 64 || len(p.Checkpoint) != 64 ||
		(v.Seq == 1 && p.Previous != "") || (v.Seq > 1 && len(p.Previous) != 64) {
		return publication{}, ErrFeed
	}
	return p, nil
}

// Head returns the last published sequence and checkpoint ID, or zero
// and the empty string for a new feed.
func (f Feed) Head(ctx context.Context) (uint64, string, error) {
	v, err := f.current(ctx, f.key())
	if err != nil || v.Seq == 0 {
		return 0, "", err
	}
	p, err := unpack(v)
	if err != nil {
		return 0, "", err
	}
	return v.Seq, p.Checkpoint, nil
}

// Both sides of a handoff must be interpretable by one authorized reader.
func (t *Tracker) contractID() string {
	if t.root != "" {
		return temporal.HashPayload([]byte("roster/v1/" + t.root + t.roster))
	}
	raw, _ := json.Marshal(struct {
		Scope                    evidence.Scope
		Queries                  map[string]Query
		Model, Definition, Rules string
	}{t.index.Scope(), t.queries, t.ontology.ModelRevision(), t.index.DefinitionID(), t.graph.RuleSetID()})
	return temporal.HashPayload(raw)
}

// Publish seals the checkpoint before advancing the feed. A stale writer
// returns false and cannot replace a newer decision. Sequence, not content
// identity, distinguishes a later return to the very same checkpoint.
func (f Feed) Publish(ctx context.Context, expected uint64, t *Tracker) (bool, error) {
	if t == nil || t.graph == nil || expected == ^uint64(0) {
		return false, profile.ErrInvalidInput
	}
	key := f.key()
	v, err := f.current(ctx, key)
	if err != nil || v.Seq != expected {
		return false, err
	}
	p := publication{Contract: t.contractID()}
	if t.root != "" {
		p.Base = t.ontology.SnapshotID()
	}
	if expected != 0 {
		last, err := unpack(v)
		if err != nil || last.Contract != p.Contract {
			return false, ErrFeed
		}
		if p.Base != last.Base && (t.parent == "" || t.parent != last.Base) {
			return false, ErrFeed
		}
		p.Previous = last.Checkpoint
	}
	p.Checkpoint, err = t.Save(ctx, f.Store)
	if err != nil {
		return false, err
	}
	data, err := json.Marshal(p)
	if err != nil {
		return false, err
	}
	return appendRecord(ctx, f.Store, key, expected, data)
}

func appendRecord(ctx context.Context, a Journal, key string, expected uint64, raw []byte) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	seq, ok, err := a.PutVersionedIf(key, expected, raw, time.Now().UnixNano(), "attribution-feed", 1)
	if err != nil || !ok {
		return false, err
	}
	if seq != expected+1 {
		return false, ErrFeed
	}
	return true, nil
}

// Delivery describes a single transition, even when the publisher is far
// ahead. Changed includes proof-only revisions. Withdrawn holds old proofs.
type Delivery struct {
	Changed   []string
	Withdrawn map[string]string
	Tracker   *Tracker
	store     Journal
	cursor    string
	seq       uint64
	id        string
	access    context.Context
}

func (d *Delivery) Sequence() uint64   { return d.seq }
func (d *Delivery) Checkpoint() string { return d.id }

// Ack advances exactly one consumer after its effects are durable. Duplicate
// or delayed acknowledgements return false. External effects must tolerate
// replay, keyed by feed, consumer and sequence.
func (d *Delivery) Ack(ctx context.Context) (bool, error) {
	if d == nil || d.store == nil || d.seq == 0 {
		return false, profile.ErrInvalidInput
	}
	if d.access != nil && d.access.Err() != nil {
		return false, d.access.Err()
	}
	return appendRecord(ctx, d.store, d.cursor, d.seq-1, []byte(d.id))
}

// Next returns nil when caught up. A failure leaves the cursor unchanged.
// The same bindings and rules must be valid for both historical checkpoints.
func (f Feed) Next(ctx context.Context, consumer string, b Bindings, rules ...dependency.Rule) (*Delivery, error) {
	return f.next(ctx, consumer, func(ctx context.Context, p publication) (*Delivery, error) {
		return f.resolve(ctx, p, b, rules, nil)
	})
}

func (f Feed) next(ctx context.Context, consumer string, resolve func(context.Context, publication) (*Delivery, error)) (*Delivery, error) {
	if consumer == "" || !utf8.ValidString(consumer) {
		return nil, profile.ErrInvalidInput
	}
	key := f.key()
	cursor := key + ":ack:" + temporal.HashPayload([]byte(consumer))
	ack, err := f.current(ctx, cursor)
	if err != nil {
		return nil, err
	}
	head, err := f.current(ctx, key)
	if err != nil {
		return nil, err
	}
	if ack.Seq > head.Seq {
		return nil, ErrFeed
	}
	if head.Seq == 0 {
		return nil, nil
	}
	last, err := unpack(head)
	if err != nil {
		return nil, err
	}
	if ack.Seq == head.Seq {
		if string(ack.Payload) != last.Checkpoint {
			return nil, ErrFeed
		}
		return nil, nil
	}
	seq := ack.Seq + 1
	p := last
	if seq < head.Seq {
		v, found, err := f.Store.GetVersion(key, seq)
		if err != nil {
			return nil, err
		}
		if !found || !validRecord(key, seq, v) {
			return nil, ErrFeed
		}
		p, err = unpack(v)
		if err != nil || p.Contract != last.Contract {
			return nil, ErrFeed
		}
	}
	if p.Previous != string(ack.Payload) {
		return nil, ErrFeed
	}
	d, err := resolve(ctx, p)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.store, d.cursor, d.seq, d.id = f.Store, cursor, seq, p.Checkpoint
	return d, nil
}

// Restore the evidence transition separately from the consumer's progress.
func (f Feed) resolve(ctx context.Context, p publication, b Bindings, rules []dependency.Rule, w *recentPair) (*Delivery, error) {
	last := w.snapshot()
	if last.result != nil && last.key == p {
		return last.result, nil
	}
	open := func(id string) (*Tracker, error) {
		if tr := last.lookup(p.Contract, id); tr != nil {
			return tr, nil
		}
		tr, err := Restore(ctx, f.Store, id, b, rules...)
		if err != nil {
			return nil, err
		}
		if tr.contractID() != p.Contract {
			return nil, ErrFeed
		}
		return tr, nil
	}
	next, err := open(p.Checkpoint)
	if err != nil {
		return nil, err
	}
	if next.root != "" && next.ontology.SnapshotID() != p.Base {
		return nil, ErrFeed
	}
	d := &Delivery{Tracker: next}
	if p.Previous == p.Checkpoint {
		w.remember(ctx, transition{key: p, previous: next, result: d})
		return d, nil
	}
	var prev *Tracker
	if p.Previous != "" {
		prev, err = open(p.Previous)
		if err != nil {
			return nil, err
		}
	}
	if prev != nil && next.root != "" && !next.includes(prev) {
		return nil, ErrFeed
	}
	var report Report
	for alias := range next.queries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if prev != nil {
			if prev.graph.SameProjection(next.graph, alias) {
				continue
			}
			target, _ := next.graph.Projected(alias, "target")
			value, _ := next.graph.Projected(alias, "value")
			report.checkWithdrawal(prev.graph, alias, target, value)
		}
		d.Changed = append(d.Changed, alias)
	}
	slices.Sort(d.Changed)
	d.Withdrawn = report.Withdrawn
	w.remember(ctx, transition{key: p, previous: prev, result: d})
	return d, nil
}
