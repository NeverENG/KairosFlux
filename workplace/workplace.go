// Package workplace owns the durable namespace for a user's knowledge.
// A handle is immutable. Opening another workplace never redirects running agents.
package workplace

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/evolution"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

type Store interface {
	evidence.Archive
	evolution.Source
}

const catalogKey = "kf:workplace:v1:catalog"

var (
	ErrInvalid  = errors.New("workplace: invalid input")
	ErrExists   = errors.New("workplace: name already in use")
	ErrNotFound = errors.New("workplace: unknown name")
	ErrCorrupt  = errors.New("workplace: inconsistent record")
)

type Info struct{ ID, Name string }

type Workplace struct {
	info    Info
	archive *namespace
}

func (w *Workplace) Info() Info { return w.info }

// Archive supplies the same namespace to snapshots, branches, studies,
// profile feeds, inboxes and their version watches. Reserve it for kernel data.
func (w *Workplace) Archive() Store { return w.archive }

func valid(name string) bool {
	return name != "" && utf8.ValidString(name) && strings.TrimSpace(name) == name
}

// One CAS publishes both name ownership and enumeration. The catalog is
// intended for small collections of workplaces, never one entry per entity.
func catalog(ctx context.Context, db Store) ([]Info, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if db == nil {
		return nil, ErrInvalid
	}
	v, ok, err := db.CurrentVersion(catalogKey)
	if err != nil || !ok {
		return nil, err
	}
	var entries []Info
	if v.LogicalKey != catalogKey || v.Seq == 0 || v.PersistedHash != v.PayloadHash() || json.Unmarshal(v.Payload, &entries) != nil || uint64(len(entries)) != v.Seq {
		return nil, ErrCorrupt
	}
	ids, names := map[string]bool{}, map[string]bool{}
	for _, e := range entries {
		raw, err := hex.DecodeString(e.ID)
		if err != nil || len(raw) != 16 || hex.EncodeToString(raw) != e.ID || !valid(e.Name) || ids[e.ID] || names[e.Name] {
			return nil, ErrCorrupt
		}
		ids[e.ID], names[e.Name] = true, true
	}
	return entries, nil
}

// List returns a private copy in creation order.
func List(ctx context.Context, db Store) ([]Info, error) { return catalog(ctx, db) }

func bind(db Store, i Info) *Workplace {
	return &Workplace{info: i, archive: &namespace{db: db, prefix: "kf:workplace:v1:" + i.ID + ":"}}
}

func Open(ctx context.Context, db Store, name string) (*Workplace, error) {
	if !valid(name) {
		return nil, ErrInvalid
	}
	entries, err := catalog(ctx, db)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if e.Name == name {
			return bind(db, e), nil
		}
	}
	return nil, ErrNotFound
}

// Create is explicit. An existing name is never silently adopted.
func Create(ctx context.Context, db Store, name string) (*Workplace, error) {
	if !valid(name) {
		return nil, ErrInvalid
	}
	var id [16]byte
	rand.Read(id[:])
	i := Info{ID: hex.EncodeToString(id[:]), Name: name}
	for {
		entries, err := catalog(ctx, db)
		if err != nil {
			return nil, err
		}
		if slices.ContainsFunc(entries, func(e Info) bool { return e.Name == name || e.ID == i.ID }) {
			return nil, ErrExists
		}
		data, err := json.Marshal(append(entries, i))
		if err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		expected := uint64(len(entries))
		seq, ok, err := db.PutVersionedIf(catalogKey, expected, data, time.Now().UnixNano(), "workplace", 1)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		if seq != expected+1 {
			return nil, ErrCorrupt
		}
		return bind(db, i), nil
	}
}

// Scope binds a local selection to this workplace without changing its interval.
// Pass a local (unqualified) name on each call.
func (w *Workplace) Scope(local evidence.Scope) evidence.Scope {
	if local.Name != "" && utf8.ValidString(local.Name) {
		local.Name = w.archive.prefix + "scope:" + local.Name
	}
	return local
}

// Source opens an independent local version stream. The caller supplies
// the logical key without a workplace or source prefix.
func (w *Workplace) Source(name string) (Store, error) {
	if !valid(name) {
		return nil, ErrInvalid
	}
	prefix := "kf:workplace-source:v1:" + w.info.ID + ":" + temporal.HashPayload([]byte(name)) + ":"
	return &namespace{db: w.archive.db, prefix: prefix}, nil
}

// Capture resolves missing readers against local sources by name. Explicit
// readers import authorized external cuts without moving the source.
func (w *Workplace) Capture(ctx context.Context, local evidence.Scope, sources ...evidence.Source) (*evidence.Snapshot, error) {
	inputs := slices.Clone(sources)
	for i, src := range inputs {
		if src.Reader != nil {
			continue
		}
		db, err := w.Source(src.Name)
		if err != nil {
			return nil, err
		}
		inputs[i].Reader = db
	}
	return evidence.Capture(ctx, w.archive, w.Scope(local), inputs...)
}

// SubscriptionID is a stable routing name for one stream and consumer.
// Pass the publisher's result to both peers. It confers no authorization.
func (w *Workplace) SubscriptionID(stream, consumer string) (string, error) {
	if !valid(stream) || !valid(consumer) {
		return "", ErrInvalid
	}
	data, err := json.Marshal([3]string{w.info.ID, stream, consumer})
	if err != nil {
		return "", err
	}
	return "workplace/v1/" + temporal.HashPayload(data), nil
}
