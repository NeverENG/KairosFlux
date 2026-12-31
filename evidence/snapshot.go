// Package evidence seals explicit source cuts into portable, content-addressed
// snapshots. Cursors are opaque assertions by adapters, never a global clock.
package evidence

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"slices"
	"unicode/utf8"

	"github.com/ChronoBrew/KairosFlux/internal/immutable"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

type Version = immutable.Version
type Reader = immutable.Reader

// Archive is a trusted local version store. Reserve kf:evidence:v1: for this package.
// An optional ArchiveConcurrency() int above one allows concurrent GetVersion
// and PutVersionedIf calls on independent blocks. Wrappers with serial state
// must not promote that method unless they synchronize their own state.
type Archive = immutable.Archive

type Ref struct {
	Key         string
	Seq         uint64
	PayloadHash string
	Source      string
}

func Pin(key string, seq uint64, payload []byte) Ref {
	return Ref{Key: key, Seq: seq, PayloadHash: temporal.HashPayload(payload)}
}

// Scope names a stable selection contract and a half-open business interval.
type Scope struct {
	Name        string
	From, Until int64
}

// Complete asserts coverage of the entire scope for this source.
type Cut struct {
	Name, Position string
	Complete       bool
	Refs           []Ref
}

type Source struct {
	Cut
	Reader Reader
}

type manifest struct {
	Format int
	Scope  Scope
	Cuts   []Cut
}

// Snapshot owns verified copies. Neither an archive nor live readers are needed
// after opening. Payloads shared by different revisions occupy one entry.
type Snapshot struct {
	id     string
	m      manifest
	blocks map[string][]byte
}

func (s *Snapshot) ID() string   { return s.id }
func (s *Snapshot) Scope() Scope { return s.m.Scope }
func (s *Snapshot) Cuts() []Cut {
	cuts := slices.Clone(s.m.Cuts)
	for i := range cuts {
		cuts[i].Refs = slices.Clone(cuts[i].Refs)
	}
	return cuts
}

// SourceView is a read-only view of a single cut. It does not copy pins.
type SourceView struct{ cut Cut }

func (s *Snapshot) Sources() map[string]SourceView {
	out := make(map[string]SourceView, len(s.m.Cuts))
	for _, c := range s.m.Cuts {
		out[c.Name] = SourceView{c}
	}
	return out
}

func (v SourceView) Complete() bool   { return v.cut.Complete }
func (v SourceView) Position() string { return v.cut.Position }
func (v SourceView) Keys() []string {
	keys := make([]string, len(v.cut.Refs))
	for i, r := range v.cut.Refs {
		keys[i] = r.Key
	}
	return keys
}

// KeysAfter iterates the frozen key order without copying the population.
// An empty cursor starts at the first key.
func (v SourceView) KeysAfter(after string) iter.Seq[string] {
	i, found := slices.BinarySearchFunc(v.cut.Refs, after, func(p Ref, k string) int { return cmp.Compare(p.Key, k) })
	if found {
		i++
	}
	return func(yield func(string) bool) {
		for _, pin := range v.cut.Refs[i:] {
			if !yield(pin.Key) {
				return
			}
		}
	}
}

func (v SourceView) Lookup(key string) (Ref, bool) {
	i, ok := slices.BinarySearchFunc(v.cut.Refs, key, func(p Ref, k string) int { return cmp.Compare(p.Key, k) })
	if !ok {
		return Ref{}, false
	}
	return v.cut.Refs[i], true
}

// Resolve requires membership, even when another pin has the same content.
func (s *Snapshot) Resolve(r Ref) ([]byte, error) {
	i, ok := slices.BinarySearchFunc(s.m.Cuts, r.Source, func(c Cut, k string) int { return cmp.Compare(c.Name, k) })
	if ok {
		view := SourceView{s.m.Cuts[i]}
		if pin, found := view.Lookup(r.Key); found && pin == r {
			return bytes.Clone(s.blocks[r.PayloadHash]), nil
		}
	}
	return nil, ErrEvidence
}

var (
	ErrInvalid  = errors.New("evidence: invalid manifest")
	ErrEvidence = immutable.ErrEvidence
)

func valid(s string) bool { return s != "" && utf8.ValidString(s) }

// Every pin carries a canonical lowercase digest. Validate its spelling
// without materializing a decoded buffer and two more hex copies.
var lowerHex = [256]bool{
	'0': true, '1': true, '2': true, '3': true, '4': true, '5': true, '6': true, '7': true,
	'8': true, '9': true, 'a': true, 'b': true, 'c': true, 'd': true, 'e': true, 'f': true,
}

func digest(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if !lowerHex[s[i]] {
			return false
		}
	}
	return true
}

func (m manifest) validate() error {
	if m.Format != 1 || !valid(m.Scope.Name) || m.Scope.From >= m.Scope.Until || len(m.Cuts) == 0 {
		return ErrInvalid
	}
	for i, c := range m.Cuts {
		if !valid(c.Name) || !valid(c.Position) || i > 0 && m.Cuts[i-1].Name >= c.Name || c.Refs == nil {
			return ErrInvalid
		}
		for j, r := range c.Refs {
			if r.Source != c.Name || !valid(r.Key) || r.Seq == 0 || !digest(r.PayloadHash) || j > 0 && c.Refs[j-1].Key >= r.Key {
				return ErrInvalid
			}
		}
	}
	return nil
}

const (
	block = "kf:evidence:v1:block:"
	root  = "kf:evidence:v1:manifest:"
)

// Capture verifies every named revision, including duplicates of known content.
// Only the final manifest publishes a cut. Retry is safe after partial writes.
func Capture(ctx context.Context, a Archive, scope Scope, sources ...Source) (*Snapshot, error) {
	return capture(ctx, a, scope, nil, sources)
}

// Advance accepts full replacement cuts but contacts upstream only for new
// or revised pins. An offline source may omit Reader for unchanged pins.
func (s *Snapshot) Advance(ctx context.Context, a Archive, sources ...Source) (*Snapshot, error) {
	if s == nil || s.id == "" {
		return nil, ErrInvalid
	}
	return capture(ctx, a, s.m.Scope, s, sources)
}

func capture(ctx context.Context, a Archive, scope Scope, base *Snapshot, sources []Source) (*Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if a == nil {
		return nil, ErrInvalid
	}
	m := manifest{Format: 1, Scope: scope}
	readers := make(map[string]Reader, len(sources))
	for _, src := range sources {
		if base == nil && src.Reader == nil && len(src.Refs) > 0 {
			return nil, ErrInvalid
		}
		c := src.Cut
		c.Refs = append([]Ref{}, c.Refs...)
		for i, r := range c.Refs {
			if r.Source == "" {
				c.Refs[i].Source = c.Name
			}
		}
		slices.SortFunc(c.Refs, func(a, b Ref) int { return cmp.Compare(a.Key, b.Key) })
		m.Cuts = append(m.Cuts, c)
		readers[c.Name] = src.Reader
	}
	slices.SortFunc(m.Cuts, func(a, b Cut) int { return cmp.Compare(a.Name, b.Name) })
	if err := m.validate(); err != nil {
		return nil, err
	}
	s := &Snapshot{m: m, blocks: make(map[string][]byte)}
	raw, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	s.id = temporal.HashPayload(raw)
	changed := make(map[Ref]bool)
	if base != nil {
		d, err := base.Diff(s)
		if err != nil {
			return nil, err
		}
		for _, ch := range d.Changes {
			changed[ch.After] = true
		}
	}
	// Verify source pins serially, including duplicates. Only independent
	// blocks may share a commit. Bound staging even for large source cuts.
	var group [immutable.BatchSize]immutable.Record
	pending := group[:0]
	for _, c := range m.Cuts {
		for _, r := range c.Refs {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			var data []byte
			if base != nil && !changed[r] {
				data = base.blocks[r.PayloadHash]
			} else {
				if readers[c.Name] == nil {
					return nil, ErrEvidence
				}
				data, err = immutable.Read(readers[c.Name], r.Key, r.Seq, r.PayloadHash)
			}
			if err != nil {
				return nil, fmt.Errorf("source %q key %q seq %d: %w", c.Name, r.Key, r.Seq, err)
			}
			if _, ok := s.blocks[r.PayloadHash]; ok {
				continue
			}
			pending = append(pending, immutable.Record{Key: block + r.PayloadHash, Hash: r.PayloadHash, Data: data})
			s.blocks[r.PayloadHash] = data
			if len(pending) == cap(pending) {
				if err := immutable.PutAll(ctx, a, "evidence", pending); err != nil {
					return nil, err
				}
				pending = pending[:0]
			}
		}
	}
	if err := immutable.PutAll(ctx, a, "evidence", pending); err != nil {
		return nil, err
	}
	if err := immutable.Put(a, root+s.id, s.id, raw, "evidence"); err != nil {
		return nil, err
	}
	return s, nil
}

// Open validates the canonical manifest and every referenced block before use.
func Open(ctx context.Context, a Reader, id string) (*Snapshot, error) {
	return openSnapshot(ctx, a, id, nil)
}

// OpenSequence returns a serial opener for one traversal of an immutable
// archive. It verifies every manifest and reuses only verified blocks from
// the immediately preceding successful open, addressed by payload hash.
// Start a fresh sequence for a new query. Use Open for an archive audit.
func OpenSequence(a Reader) func(context.Context, string) (*Snapshot, error) {
	var prior *Snapshot
	return func(ctx context.Context, id string) (*Snapshot, error) {
		s, err := openSnapshot(ctx, a, id, prior)
		if err == nil {
			prior = s
		}
		return s, err
	}
}

func openSnapshot(ctx context.Context, a Reader, id string, prior *Snapshot) (*Snapshot, error) {
	if a == nil || !digest(id) {
		return nil, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	raw, err := immutable.ReadView(a, root+id, 1, id)
	if err != nil {
		return nil, err
	}
	s := &Snapshot{id: id}
	if json.Unmarshal(raw, &s.m) != nil || s.m.validate() != nil {
		return nil, ErrInvalid
	}
	canonical, err := json.Marshal(s.m)
	if err != nil || !bytes.Equal(canonical, raw) {
		return nil, ErrInvalid
	}
	// Large cuts can have identical payloads. Bound the initial reserve.
	s.blocks = make(map[string][]byte, min(512, len(s.m.Cuts[0].Refs)))
	for _, c := range s.m.Cuts {
		for _, r := range c.Refs {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if _, ok := s.blocks[r.PayloadHash]; ok {
				continue
			}
			if prior != nil {
				if data, ok := prior.blocks[r.PayloadHash]; ok {
					s.blocks[r.PayloadHash] = data
					continue
				}
			}
			data, err := immutable.Read(a, block+r.PayloadHash, 1, r.PayloadHash)
			if err != nil {
				return nil, fmt.Errorf("block %s: %w", r.PayloadHash, err)
			}
			s.blocks[r.PayloadHash] = data
		}
	}
	return s, nil
}

// Complete reports the conjunction of source coverage without copying pins.
func (s *Snapshot) Complete() bool {
	for _, c := range s.m.Cuts {
		if !c.Complete {
			return false
		}
	}
	return len(s.m.Cuts) > 0
}
