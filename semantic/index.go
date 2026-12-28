package semantic

import (
	"context"
	"encoding/binary"
	"slices"
	"strings"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/storage"
)

// Index adapts one versioned database to the same scalar vocabulary used by
// Discover. The source is a logical namespace, not the version's writer ID.
type Index struct {
	model            Model
	source, revision string
	layout           *Partitions
	partition        string
}

func (m Model) Index(source string) (Index, error) {
	if m.Decode == nil || !valid(m.Revision) || !valid(source) {
		return Index{}, belief.ErrInvalid
	}
	return Index{model: m, source: source, revision: term("kf:semantic-index:1", source, m.Revision)}, nil
}

// Length framing keeps arbitrary paths, tokens and model names distinct.
func term(parts ...string) string {
	// Keep common terms on the stack. For long terms, write the remaining
	// bytes directly into the result instead of growing a second buffer.
	var frame [128]byte
	b := frame[:0]
	for i, s := range parts {
		if len(s) > cap(b)-len(b)-binary.MaxVarintLen64 {
			return extendedTerm(b, parts[i:])
		}
		b = binary.AppendUvarint(b, uint64(len(s)))
		b = append(b, s...)
	}
	return string(b)
}

func extendedTerm(prefix []byte, parts []string) string {
	var b strings.Builder
	size := len(prefix)
	for _, s := range parts {
		size += len(s) + binary.MaxVarintLen64
	}
	b.Grow(size)
	b.Write(prefix)
	var buf [binary.MaxVarintLen64]byte
	for _, s := range parts {
		n := binary.PutUvarint(buf[:], uint64(len(s)))
		b.Write(buf[:n])
		b.WriteString(s)
	}
	return b.String()
}

func (i Index) Projection() storage.Projection {
	width := 0
	if i.layout != nil {
		width = i.layout.width
	}
	return storage.Projection{
		PartitionBytes: width,
		Revision:       i.revision,
		Target:         temporal.CurrentTarget,
		Terms: func(k, v []byte, emit func(string)) error {
			logical, seq, ok := temporal.ParseVersionStorageKey(string(k))
			if !ok || seq == 0 {
				return nil
			}
			source := i.source
			if width > 0 {
				if len(logical) <= width {
					return nil
				}
				source = i.layout.resolve(logical[:width])
				if source == "" {
					return nil
				}
				logical = logical[width:]
				emit(term("row"))
			}
			record, ok := temporal.DecodeCheckedVersion(v)
			if !ok {
				return evidence.ErrEvidence
			}
			f, attrs, err := i.model.decode(source, logical, record.Payload)
			if err != nil {
				return err
			}
			emit(term("family", f.Template))
			for path, a := range attrs {
				if a.Token == "" {
					continue
				}
				emit(term("at", path, a.Token))
				emit(term("any", a.Token))
			}
			return nil
		},
		Anchor: func(k []byte) string {
			logical, _, _ := temporal.ParseVersionStorageKey(string(k))
			return temporal.CurrentStorageKey(logical)
		},
		Visible: func(k, v, anchor []byte) (bool, error) {
			_, seq, ok := temporal.ParseVersionStorageKey(string(k))
			if !ok || seq == 0 || anchor == nil {
				return false, nil
			}
			head, ok := temporal.DecodeCurrentValue(anchor)
			if !ok || head.Seq == 0 {
				return false, evidence.ErrEvidence
			}
			if seq != head.Seq {
				return false, nil
			}
			record, ok := temporal.DecodeCheckedVersion(v)
			if !ok || head.PayloadHash != record.PayloadHash() {
				return false, evidence.ErrEvidence
			}
			return true, nil
		},
	}
}

type IndexedReader interface {
	evidence.Reader
	LookupTerms(context.Context, string, ...string) ([]storage.LogEntry, storage.ProbeStats, error)
}

// Filter is conjunctive. Contains needs no field names. Equal uses canonical
// paths (including key segments); all conditions must hold on the same row.
type Filter struct {
	Template string
	Equal    map[string]string
	Contains []string
}

func (f Filter) terms() ([]string, error) {
	var out []string
	if f.Template != "" {
		if !valid(f.Template) {
			return nil, belief.ErrInvalid
		}
		out = append(out, term("family", f.Template))
	}
	for path, v := range f.Equal {
		if !valid(path) || !valid(v) {
			return nil, belief.ErrInvalid
		}
		// Every positional token is also emitted without its path. Their
		// independent signature bits reduce collisions without a format change.
		// Keep the positional term: the same value elsewhere is not a match.
		out = append(out, term("at", path, v), term("any", v))
	}
	for _, v := range f.Contains {
		if !valid(v) {
			return nil, belief.ErrInvalid
		}
		out = append(out, term("any", v))
	}
	if len(out) == 0 {
		return nil, belief.ErrInvalid
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}

// Select returns exact current pins ready for Capture or Snapshot.Advance.
// A filtered result cannot assert completeness of the whole source.
func (i Index) Select(ctx context.Context, db IndexedReader, position string, f Filter) (evidence.Source, storage.ProbeStats, error) {
	if db == nil || !valid(position) || i.revision == "" {
		return evidence.Source{}, storage.ProbeStats{}, belief.ErrInvalid
	}
	terms, err := i.terms(f)
	if err != nil {
		return evidence.Source{}, storage.ProbeStats{}, err
	}
	rows, stats, err := db.LookupTerms(ctx, i.revision, terms...)
	if err != nil {
		return evidence.Source{}, stats, err
	}
	return i.bind(ctx, db, position, rows, stats)
}

var ErrRowLimit = storage.ErrRowLimit

// Watch is a pull-based selection. Read again after writes and pass the
// returned Source to Snapshot.Advance to preserve old evidence.
type Watch struct {
	index  Index
	db     evidence.Reader
	cursor *storage.TermCursor
}

type TrackingReader interface {
	evidence.Reader
	TrackTerms(revision string, terms ...string) *storage.TermCursor
}

func (i Index) Watch(db TrackingReader, f Filter) (*Watch, error) {
	if db == nil || i.revision == "" {
		return nil, belief.ErrInvalid
	}
	terms, err := i.terms(f)
	if err != nil {
		return nil, err
	}
	return &Watch{i, db, db.TrackTerms(i.revision, terms...)}, nil
}

func (w *Watch) Read(ctx context.Context, position string) (evidence.Source, storage.ProbeStats, error) {
	return w.ReadLimit(ctx, position, 0)
}

// ReadLimit returns a whole selection or ErrRowLimit. Zero means unlimited.
func (w *Watch) ReadLimit(ctx context.Context, position string, maxRows int) (evidence.Source, storage.ProbeStats, error) {
	src, _, stats, err := w.ReadSince(ctx, position, maxRows, WatchStamp{})
	return src, stats, err
}

// WatchStamp binds an in-process result to the source and cut position.
// It is not a snapshot ID or an authorization to read an archive.
type WatchStamp struct {
	rows             storage.TermStamp
	source, position string
}

func (s WatchStamp) Same(other WatchStamp) bool {
	return s.rows.Same(other.rows) && s.source == other.source && s.position == other.position
}

// ReadSince omits the source only on a successful stamp.Same(prior).
// Keep the returned stamp only after successfully consuming the new cut.
func (w *Watch) ReadSince(ctx context.Context, position string, maxRows int, prior WatchStamp) (evidence.Source, WatchStamp, storage.ProbeStats, error) {
	if w == nil || w.cursor == nil || !valid(position) {
		return evidence.Source{}, WatchStamp{}, storage.ProbeStats{}, belief.ErrInvalid
	}
	if prior.source != w.index.source || prior.position != position {
		prior = WatchStamp{}
	}
	rows, mark, stats, err := w.cursor.ReadSince(ctx, maxRows, prior.rows)
	if err != nil {
		return evidence.Source{}, WatchStamp{}, stats, err
	}
	if mark.Same(prior.rows) {
		return evidence.Source{}, prior, stats, nil
	}
	src, stats, err := w.index.bind(ctx, w.db, position, rows, stats)
	if err != nil {
		return evidence.Source{}, WatchStamp{}, stats, err
	}
	return src, WatchStamp{mark, w.index.source, position}, stats, nil
}

func (i Index) bind(ctx context.Context, db evidence.Reader, position string, rows []storage.LogEntry, stats storage.ProbeStats) (evidence.Source, storage.ProbeStats, error) {
	cut := evidence.Cut{Name: i.source, Position: position, Refs: make([]evidence.Ref, 0, len(rows))}
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return evidence.Source{}, stats, err
		}
		key, seq, ok := temporal.ParseVersionStorageKey(string(row.Key))
		v, decoded := temporal.DecodeCheckedVersion(row.Value)
		if !ok || !decoded || seq == 0 {
			return evidence.Source{}, stats, evidence.ErrEvidence
		}
		if i.partition != "" {
			key, ok = strings.CutPrefix(key, i.partition)
			if !ok || key == "" {
				return evidence.Source{}, stats, evidence.ErrEvidence
			}
		}
		pin := evidence.Pin(key, seq, v.Payload)
		pin.Source = i.source
		cut.Refs = append(cut.Refs, pin)
	}
	return evidence.Source{Cut: cut, Reader: db}, stats, nil
}
