// Package branch manages immutable, snapshot-bound knowledge overlays.
// A fork shares a commit. Only publication writes the named head.
package branch

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/immutable"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

const (
	// Space is reserved for editable claims. Other projections are read-only.
	Space  = "kairos.branch"
	prefix = "kf:branch:v1:"
)

var (
	ErrAlreadyMerged = errors.New("branch: source is already an ancestor")
	ErrInvalid       = errors.New("branch: invalid operation")
	ErrStale         = errors.New("branch: head already exists or has advanced")
	ErrConflict      = errors.New("branch: unresolved conflict")
	ErrBase          = errors.New("branch: no unique common ancestor")
	ErrReview        = errors.New("branch: combined outputs need review")
)

type Store interface {
	evidence.Archive
	CurrentVersion(string) (evidence.Version, bool, error)
}

type basis struct {
	Snapshot    string
	Projections []dependency.Projection
}

type commit struct {
	Basis, Actor, Graph string
	Parents             []string
	Claims              map[string]Claim
}

// Branch is an immutable handle to one published revision, not a live cursor.
type Branch struct {
	store    Store
	name, id string
	seq      uint64
	tip      commit
	in       dependency.Input
	graph    *dependency.Graph
}

func (b *Branch) ID() string               { return b.id }
func (b *Branch) Name() string             { return b.name }
func (b *Branch) Graph() *dependency.Graph { return b.graph }
func (b *Branch) Parents() []string        { return slices.Clone(b.tip.Parents) }
func (b *Branch) Actor() string            { return b.tip.Actor }
func (b *Branch) Get(key string) ([]byte, bool) {
	c, ok := b.tip.Claims[key]
	if !ok || c.Delete {
		return nil, false
	}
	return slices.Clone(c.Value), true
}

func valid(s string) bool     { return s != "" && utf8.ValidString(s) }
func head(name string) string { return prefix + "head:" + temporal.HashPayload([]byte(name)) }

func save(a Store, kind string, obj any) (string, error) {
	raw, err := json.Marshal(obj)
	if err != nil {
		return "", err
	}
	id := temporal.HashPayload(raw)
	if err := immutable.Put(a, prefix+kind+":"+id, id, raw, "branch"); err != nil {
		return "", err
	}
	return id, nil
}

func load(a Store, kind, id string, obj any) error {
	if _, err := hex.DecodeString(id); err != nil || len(id) != 64 {
		return ErrInvalid
	}
	raw, err := immutable.Read(a, prefix+kind+":"+id, 1, id)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, obj)
}

func (b *Branch) input(claims map[string]Claim) dependency.Input {
	fields := make(dependency.Fields, len(claims))
	for k, c := range claims {
		if !c.Delete {
			fields[k] = c.Value
		}
	}
	p := dependency.Projection{SnapshotID: b.in.Snapshot.ID(), Values: map[string]dependency.Fields{Space: fields}}
	return dependency.Input{Snapshot: b.in.Snapshot, Projections: append(slices.Clip(b.in.Projections), p)}
}

// Create seals the fixed inputs once. The evidence snapshot must already be
// in this archive so the branch can be reopened without contacting upstream.
func Create(ctx context.Context, a Store, name, actor string, in dependency.Input, rules ...dependency.Rule) (*Branch, error) {
	if a == nil || !valid(name) || !valid(actor) || in.Snapshot == nil {
		return nil, ErrInvalid
	}
	s, err := evidence.Open(ctx, a, in.Snapshot.ID())
	if err != nil {
		return nil, err
	}
	base := basis{s.ID(), in.Projections}
	b := &Branch{name: name, store: a, in: dependency.Input{Snapshot: s, Projections: in.Projections}}
	c := commit{Actor: actor, Claims: map[string]Claim{}}
	g, err := dependency.Build(ctx, b.input(c.Claims), rules...)
	if err != nil {
		return nil, err
	}
	c.Basis, err = save(a, "basis", base)
	if err != nil {
		return nil, err
	}
	// Own a canonical copy of all projection maps and byte slices.
	var owned basis
	if err := load(a, "basis", c.Basis, &owned); err != nil {
		return nil, err
	}
	b.in.Projections = owned.Projections
	return b.publish(ctx, c, g)
}

// Open verifies the head, commit, evidence and dependency checkpoint. It does
// not invoke rule callbacks.
func Open(ctx context.Context, a Store, name string, rules ...dependency.Rule) (*Branch, error) {
	if a == nil || !valid(name) {
		return nil, ErrInvalid
	}
	v, ok, err := a.CurrentVersion(head(name))
	if err != nil {
		return nil, err
	}
	if !ok || v.Seq == 0 || v.LogicalKey != head(name) {
		return nil, ErrInvalid
	}
	b := &Branch{store: a, name: name, id: string(v.Payload), seq: v.Seq}
	if err := load(a, "commit", b.id, &b.tip); err != nil {
		return nil, err
	}
	var base basis
	if err := load(a, "basis", b.tip.Basis, &base); err != nil {
		return nil, err
	}
	s, err := evidence.Open(ctx, a, base.Snapshot)
	if err != nil {
		return nil, err
	}
	b.in = dependency.Input{Snapshot: s, Projections: base.Projections}
	b.graph, err = dependency.Restore(ctx, a, b.tip.Graph, b.input(b.tip.Claims), rules...)
	if err != nil {
		return nil, err
	}
	return b, nil
}

// Fork creates a new name at this exact commit, including for historical handles.
func (b *Branch) Fork(ctx context.Context, name string) (*Branch, error) {
	if !valid(name) {
		return nil, ErrInvalid
	}
	copy := *b
	copy.name, copy.seq = name, 0
	return copy.move(ctx)
}

func (b *Branch) publish(ctx context.Context, c commit, g *dependency.Graph) (*Branch, error) {
	graph, err := g.Save(ctx, b.store)
	if err != nil {
		return nil, err
	}
	c.Graph = graph
	id, err := save(b.store, "commit", c)
	if err != nil {
		return nil, err
	}
	next := *b
	next.id, next.tip, next.graph = id, c, g
	return next.move(ctx)
}

func (b *Branch) move(ctx context.Context) (*Branch, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	seq, ok, err := b.store.PutVersionedIf(head(b.name), b.seq, []byte(b.id), time.Now().UnixNano(), "branch", 1)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrStale
	}
	next := *b
	next.seq = seq
	return &next, nil
}
