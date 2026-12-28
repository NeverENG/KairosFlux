package storage

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"os"
	"slices"
	"sync/atomic"
)

var ErrRowLimit = errors.New("storage: term result exceeds row limit")

// TermCursor is a caller-owned, bounded hint for one repeated intersection.
// It holds no file descriptors. Dropping it never changes query semantics.
type TermCursor struct {
	gate     chan struct{}
	engine   *Engine
	revision string
	terms    []string
	prev     atomic.Pointer[termPrefix]
}

// A query observes logical changes, not file placement. Every change is
// either in the bounded write history or fenced by the untracked generation.
type termView struct {
	untracked, epoch uint64
}

// Caller holds m.mu. A full probe also holds sst.mu while pinning files.
func (m *Engine) termView() termView {
	return termView{m.sst.untracked.Load(), m.termEpoch}
}

// TermStamp identifies one verified result in this process. It retains no
// rows or table handles. The zero stamp never matches, even another zero.
type TermStamp struct{ id *byte }

func (s TermStamp) Same(other TermStamp) bool { return s.id != nil && s == other }

type termPrefix struct {
	stamp         TermStamp
	fence         *termFence
	view          termView
	exact         []LogEntry
	over          int // Proven to exceed this positive limit in view. No partial rows.
	files         []*SSTableMeta
	hits, anchors map[string][]byte
}

func (m *Engine) TrackTerms(revision string, terms ...string) *TermCursor {
	return &TermCursor{
		gate: make(chan struct{}, 1), engine: m,
		revision: revision, terms: slices.Clone(terms),
	}
}

func (c *TermCursor) Read(ctx context.Context) ([]LogEntry, ProbeStats, error) {
	return c.ReadLimit(ctx, 0)
}

// ReadLimit rejects an oversized result without returning a partial selection.
// Zero means unlimited. The limit counts only verified, visible rows.
func (c *TermCursor) ReadLimit(ctx context.Context, maxRows int) ([]LogEntry, ProbeStats, error) {
	rows, _, stats, err := c.ReadSince(ctx, maxRows, TermStamp{})
	return rows, stats, err
}

// ReadSince checks the same visibility fences and limit as ReadLimit.
// On success, stamp.Same(prior) means rows were omitted. Otherwise consume
// the entire result, even if empty. Large uncached results have no stamp.
func (c *TermCursor) ReadSince(ctx context.Context, maxRows int, prior TermStamp) ([]LogEntry, TermStamp, ProbeStats, error) {
	if maxRows < 0 {
		return nil, TermStamp{}, ProbeStats{}, ErrRowLimit
	}
	if c.engine == nil {
		return nil, TermStamp{}, ProbeStats{}, ErrProjection
	}
	if err := ctx.Err(); err != nil {
		return nil, TermStamp{}, ProbeStats{}, err
	}
	prev := c.prev.Load()
	if rows, stamp, stats, err := c.cached(ctx, prev, maxRows, prior); stats.ReusedResult || err != nil {
		return rows, stamp, stats, err
	}
	// Only misses queue behind a scan. A cancelled waiter never needs
	// the current reader to finish verification.
	select {
	case c.gate <- struct{}{}:
		defer func() { <-c.gate }()
	case <-c.engine.stopCh:
		return nil, TermStamp{}, ProbeStats{}, os.ErrClosed
	case <-ctx.Done():
		return nil, TermStamp{}, ProbeStats{}, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return nil, TermStamp{}, ProbeStats{}, err
	}
	if latest := c.prev.Load(); latest != prev {
		prev = latest
		if rows, stamp, stats, err := c.cached(ctx, prev, maxRows, prior); stats.ReusedResult || err != nil {
			return rows, stamp, stats, err
		}
	}
	// probeTerms clones the maps before applying overlays. Publish the
	// new immutable prefix only after a complete read or proven overflow.
	var next termPrefix
	if prev != nil {
		next = *prev
	}
	rows, stats, err := c.engine.probeTerms(ctx, &next, maxRows, c.revision, c.terms...)
	if err == errVerifiedOverflow {
		c.prev.Store(&next)
		return nil, TermStamp{}, stats, ErrRowLimit
	}
	if err != nil {
		return nil, TermStamp{}, stats, err
	}
	if next.exact != nil {
		next.stamp = TermStamp{new(byte)}
	}
	c.prev.Store(&next)
	return rows, next.stamp, stats, nil
}

func (c *TermCursor) cached(ctx context.Context, prev *termPrefix, maxRows int, prior TermStamp) ([]LogEntry, TermStamp, ProbeStats, error) {
	if prev == nil || (prev.exact == nil && (maxRows == 0 || maxRows > prev.over)) {
		return nil, TermStamp{}, ProbeStats{}, nil
	}
	m := c.engine
	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()
		return nil, TermStamp{}, ProbeStats{}, os.ErrClosed
	}
	current := m.termView()
	// A cold partition can outlive the global write ring. Use the exact
	// term fence when its bucket changed, including hash collisions.
	ok := current == prev.view
	if !ok && m.partitionEpochs != nil && prev.view.untracked == current.untracked {
		ok = m.partitionEpochs[m.partitionSlot([]byte(c.terms[0]))] <= prev.view.epoch
	}
	if !ok {
		ok = m.unchanged(prev, current)
	}
	m.mu.RUnlock()
	if !ok {
		return nil, TermStamp{}, ProbeStats{}, nil
	}
	if current != prev.view && ctx.Err() == nil {
		// Advance the watermark without copying immutable rows. A slow reader
		// must never replace a newer verification published by another reader.
		next := *prev
		next.view = current
		c.prev.CompareAndSwap(prev, &next)
	}
	stats := ProbeStats{ReusedResult: true, ReusedTables: len(m.sst.Metas())}
	if prev.over > 0 || (maxRows > 0 && len(prev.exact) > maxRows) {
		return nil, TermStamp{}, stats, ErrRowLimit
	}
	if prev.stamp.Same(prior) {
		return nil, prev.stamp, stats, ctx.Err()
	}
	return copyResult(prev.exact), prev.stamp, stats, ctx.Err()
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

// An empty selection is also a reusable result. Nil means uncached.
// Caller-visible slices must never alias the cached rows.
func copyResult(rows []LogEntry) []LogEntry {
	left := 1 << 20
	for _, row := range rows {
		left -= len(row.Key) + len(row.Value) + 64
		if left < 0 {
			return nil
		}
	}
	out := make([]LogEntry, len(rows))
	// Short keys and values share a bounded allocation. Capping every slice
	// prevents append from reaching another field. Large values stay independent
	// so retaining one key cannot keep an entire large result alive.
	const slab = 16 << 10
	for start := 0; start < len(rows); {
		size, end := 0, start
		for end < len(rows) {
			n := len(rows[end].Key) + len(rows[end].Value)
			if n > slab-size {
				break
			}
			size += n
			end++
		}
		if start == end {
			out[start] = LogEntry{Key: bytes.Clone(rows[start].Key), Value: bytes.Clone(rows[start].Value)}
			start++
			continue
		}
		buf := make([]byte, size)
		for ; start < end; start++ {
			out[start].Key = takeField(&buf, rows[start].Key)
			out[start].Value = takeField(&buf, rows[start].Value)
		}
	}
	return out
}

func takeField(buf *[]byte, src []byte) []byte {
	if src == nil {
		return nil
	}
	n := copy(*buf, src)
	dst := (*buf)[:n:n]
	*buf = (*buf)[n:]
	return dst
}
