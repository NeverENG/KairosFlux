package storage

import (
	"context"
	"maps"
	"slices"
	"sync"
)

// TermCursor is a caller-owned, bounded hint for one repeated intersection.
// It holds no file descriptors. Dropping it never changes query semantics.
type TermCursor struct {
	mu       sync.Mutex
	engine   *Engine
	revision string
	terms    []string
	prev     termPrefix
}

type termPrefix struct {
	files         []*SSTableMeta
	hits, anchors map[string][]byte
}

func (m *Engine) TrackTerms(revision string, terms ...string) *TermCursor {
	return &TermCursor{engine: m, revision: revision, terms: slices.Clone(terms)}
}

func (c *TermCursor) Read(ctx context.Context) ([]LogEntry, ProbeStats, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.engine == nil {
		return nil, ProbeStats{}, ErrProjection
	}
	return c.engine.probeTerms(ctx, &c.prev, c.revision, c.terms...)
}

func (prev *termPrefix) reuse(tables []termTable) int {
	if prev == nil || len(prev.files) > len(tables) {
		return 0
	}
	for i, m := range prev.files {
		if tables[i].meta != m {
			return 0
		}
	}
	return len(prev.files)
}

// Never retain mutable overlays. A new anchor key outside the cached set
// requires checking the older tables too, even on an otherwise perfect hit.
func (prev *termPrefix) anchorStart(n int, anchors map[string][]byte) int {
	if n == 0 {
		return 0
	}
	for k := range anchors {
		if _, ok := prev.anchors[k]; !ok {
			return 0
		}
	}
	for k := range anchors {
		anchors[k] = prev.anchors[k]
	}
	return n
}

// Bound retained key/value bytes and allow for map overhead. A broad
// query simply continues without caching a prefix.
func retain(rows map[string][]byte) map[string][]byte {
	left := 4 << 20
	for k, v := range rows {
		left -= len(k) + len(v) + 80
		if left < 0 {
			return nil
		}
	}
	return maps.Clone(rows)
}
