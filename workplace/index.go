package workplace

import (
	"context"
	"encoding/json"
	"slices"
	"strings"

	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/evolution"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/semantic"
	"github.com/ChronoBrew/KairosFlux/storage"
)

// Index describes a shared engine projection. Only source names are
// declared. Workplaces, key families, fields and concrete keys can arrive later.
type Index struct {
	layout semantic.Partitions
	model  semantic.Model
}

const sourceRoot = "kf:workplace-source:v1:"
const sourceOffset = len(sourceRoot) + 32 + 1
const sourceWidth = sourceOffset + 64 + 1

func sourcePrefix(id, name string) string {
	return sourceRoot + id + ":" + temporal.HashPayload([]byte(name)) + ":"
}

// NewIndex freezes the source dictionary for deterministic flush and recovery.
// The physical address contains a digest, so a source-sensitive decoder needs
// this dictionary even before the workplace catalog is available at startup.
func NewIndex(model semantic.Model, sources ...string) (Index, error) {
	if len(sources) == 0 {
		return Index{}, ErrInvalid
	}
	names := slices.Clone(sources)
	slices.Sort(names)
	byDigest := make(map[string]string, len(names))
	for _, name := range names {
		digest := temporal.HashPayload([]byte(name))
		if !valid(name) || byDigest[digest] != "" {
			return Index{}, ErrInvalid
		}
		byDigest[digest] = name
	}
	data, err := json.Marshal(names)
	if err != nil {
		return Index{}, err
	}
	layout, err := model.Partitions("workplace/v1/"+temporal.HashPayload(data), sourceWidth, func(prefix string) string {
		if !strings.HasPrefix(prefix, sourceRoot) || prefix[sourceOffset-1] != ':' || prefix[sourceWidth-1] != ':' {
			return ""
		}
		return byDigest[prefix[sourceOffset:sourceWidth-1]]
	})
	return Index{layout, model}, err
}

func (i Index) Projection() storage.Projection { return i.layout.Projection() }

type indexEngine interface {
	semantic.IndexedReader
	semantic.TrackingReader
	WatchPrefix(string, *evolution.Signal) func()
}

// Keep the physical lookup methods private. Evidence resolves against
// local keys, while probes and committed notifications share the same prefix.
type indexReader struct {
	*namespace
	engine indexEngine
}

func (r *indexReader) WatchPublications(s *evolution.Signal) func() {
	return r.engine.WatchPrefix(r.prefix, s)
}
func (r *indexReader) LookupTerms(ctx context.Context, revision string, terms ...string) ([]storage.LogEntry, storage.ProbeStats, error) {
	if len(terms) == 0 || terms[0] != r.prefix {
		return nil, storage.ProbeStats{}, storage.ErrProjection
	}
	return r.engine.LookupTerms(ctx, revision, terms...)
}
func (r *indexReader) TrackTerms(revision string, terms ...string) *storage.TermCursor {
	if len(terms) == 0 || terms[0] != r.prefix {
		return nil
	}
	return r.engine.TrackTerms(revision, terms...)
}

type IndexedSource struct {
	*namespace
	index  semantic.Index
	reader *indexReader
}

func (i Index) Bind(w *Workplace, name string) (*IndexedSource, error) {
	if w == nil || !valid(name) {
		return nil, ErrInvalid
	}
	engine, ok := w.archive.db.(indexEngine)
	if !ok {
		return nil, storage.ErrProjection
	}
	prefix := sourcePrefix(w.info.ID, name)
	idx, err := i.layout.Index(prefix)
	if err != nil {
		return nil, err
	}
	store := &namespace{db: w.archive.db, prefix: prefix}
	return &IndexedSource{store, idx, &indexReader{store, engine}}, nil
}

func (s *IndexedSource) Select(ctx context.Context, position string, f semantic.Filter) (evidence.Source, storage.ProbeStats, error) {
	return s.index.Select(ctx, s.reader, position, f)
}
func (s *IndexedSource) Watch(f semantic.Filter) (*semantic.Watch, error) {
	return s.index.Watch(s.reader, f)
}
func (s *IndexedSource) Subscribe(f semantic.Filter, limit int) (semantic.Subscription, error) {
	return s.index.Subscribe(s.reader, f, limit)
}

// SubscribeAll observes all current rows, including previously unseen families.
func (s *IndexedSource) SubscribeAll(limit int) (semantic.Subscription, error) {
	return s.index.SubscribeAll(s.reader, limit)
}
