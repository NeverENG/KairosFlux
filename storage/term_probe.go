package storage

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"maps"
	"math/bits"
	"os"
	"slices"
	"sort"
)

var ErrProjection = errors.New("storage: missing or incompatible term projection")

// Distinguish our own exact count from errors returned by projections.
var errVerifiedOverflow = errors.New("storage: verified overflow")

type ProbeStats struct {
	ReusedResult                                                                                 bool
	MemoryRows, IndexBytes, BlocksRead, BlocksSkipped, ShadowBlocks, FallbackBlocks, RowsChecked int
	AnchorBlocks, HiddenRows, ReusedTables                                                       int
}

type termTable struct {
	meta  *SSTableMeta
	path  string
	file  *os.File
	index *blockIndex
}

// Inline columns borrow the already pinned main file. Only the separate
// sidecar is owned by this probe. Both use stripe-relative CRC offsets.
func (t termTable) openTerms() (io.ReaderAt, *os.File) {
	if t.index.termOffset != 0 {
		size := stripeBytesFor(len(t.index.entries))
		return io.NewSectionReader(t.file, t.index.termOffset, size), nil
	}
	f, err := os.Open(t.path + termSuffix)
	if err != nil {
		return nil, nil
	}
	return f, f
}

// Projected writes own immutable key/value bytes. Pin only slice headers
// and the signature decision, ordered dirty then active for last-write wins.
type termRow struct {
	key, value []byte
	candidate  bool
}

type probe struct {
	view    termView
	project Projection
	buffer  *bufio.Reader
	want    signature
	columns []uint8
	stats   ProbeStats
	// Only possible hits survive each generation.
	hits    map[string][]byte
	anchors map[string][]byte
}

// LookupTerms returns the exact intersection in physical key order. Signatures
// select candidates; only the latest visible value is decoded for verification.
func (m *Engine) LookupTerms(ctx context.Context, revision string, terms ...string) ([]LogEntry, ProbeStats, error) {
	return m.probeTerms(ctx, nil, 0, revision, terms...)
}

func (m *Engine) probeTerms(ctx context.Context, prev *termPrefix, maxRows int, revision string, terms ...string) ([]LogEntry, ProbeStats, error) {
	p := probe{project: m.opts.Projection, hits: map[string][]byte{}}
	project := m.opts.Projection
	if !project.enabled() || project.Revision != revision || len(terms) == 0 {
		return nil, p.stats, ErrProjection
	}
	if err := ctx.Err(); err != nil {
		return nil, p.stats, err
	}
	for _, t := range terms {
		p.want.add(t)
	}
	tables, mem, err := p.pin(ctx, m)
	defer func() {
		for _, t := range tables {
			m.sst.closeRef(t.path)
		}
	}()
	if err != nil {
		return nil, p.stats, err
	}
	skip := prev.reuse(tables)
	p.stats.ReusedTables = skip
	if skip > 0 {
		p.hits = maps.Clone(prev.hits)
	}
	if err := m.scanCandidates(ctx, &p, tables[skip:], revision); err != nil {
		return nil, p.stats, err
	}
	var next termPrefix
	if prev != nil {
		next.hits = retain(p.hits)
		if next.hits != nil {
			for _, t := range tables {
				next.files = append(next.files, t.meta)
			}
		}
	}
	for _, row := range mem {
		if row.candidate {
			p.hits[string(row.key)] = row.value
		} else if len(p.hits) != 0 {
			delete(p.hits, string(row.key))
		}
	}
	if project.Anchor != nil && len(p.hits) > 0 {
		p.anchors = map[string][]byte{}
		for k := range p.hits {
			p.anchors[project.Anchor([]byte(k))] = nil
		}
		start := prev.anchorStart(skip, p.anchors)
		for _, t := range tables[start:] {
			if err := p.scan(ctx, t, revision); err != nil {
				return nil, p.stats, err
			}
		}
		if next.hits != nil {
			next.anchors = retain(p.anchors)
		}
		for _, row := range mem {
			if _, exists := p.anchors[string(row.key)]; exists {
				p.anchors[string(row.key)] = row.value
			}
		}
	}
	out, err := p.verify(ctx, terms, maxRows)
	if err == errVerifiedOverflow && prev != nil {
		*prev = termPrefix{view: p.view, over: maxRows}
	}
	if err != nil {
		return nil, p.stats, err
	}
	if err := ctx.Err(); err != nil {
		return nil, p.stats, err
	}
	if prev != nil {
		next.view = p.view
		next.exact = copyResult(out)
		if next.exact != nil {
			next.fence = p.fence()
		}
		*prev = next
	}
	return out, p.stats, nil
}

// If candidates outnumber anchors at least two to one, probe the candidate set by the
// current keys before sorting. Never prune the retained prefix: a later
// anchor update can make any historical candidate visible again.
func (p *probe) verificationKeys(ctx context.Context) ([]string, error) {
	if p.project.Target != nil && len(p.anchors) > 0 && len(p.anchors) <= len(p.hits)/2 {
		keys := make([]string, 0, len(p.anchors))
		for anchor, raw := range p.anchors {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			key, ok := p.project.Target(anchor, raw)
			if !ok || p.project.Anchor([]byte(key)) != anchor {
				return p.allKeys(), nil
			}
			if _, hit := p.hits[key]; hit {
				keys = append(keys, key)
			}
		}
		p.stats.HiddenRows += len(p.hits) - len(keys)
		return keys, nil
	}
	return p.allKeys(), nil
}

func (p *probe) allKeys() []string {
	keys := make([]string, 0, len(p.hits))
	for k := range p.hits {
		keys = append(keys, k)
	}
	return keys
}

func (p *probe) verify(ctx context.Context, terms []string, maxRows int) ([]LogEntry, error) {
	if len(p.hits) == 0 {
		return nil, nil
	}
	lastSeen := map[string]int{}
	for _, term := range terms {
		lastSeen[term] = 0
	}
	keys, err := p.verificationKeys(ctx)
	if err != nil {
		return nil, err
	}
	slices.Sort(keys)
	// Stamp each requested term once per verified row. A signature hit
	// never counts as proof, even when all its bits are set.
	var row, matched int
	emit := func(term string) {
		if seen, ok := lastSeen[term]; ok && seen != row {
			lastSeen[term] = row
			matched++
		}
	}
	accepted := keys[:0]
	for _, k := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		v := p.hits[k]
		if p.project.Visible != nil {
			visible, err := p.project.Visible([]byte(k), v, p.anchors[p.project.Anchor([]byte(k))])
			if err != nil {
				return nil, err
			}
			if !visible {
				p.stats.HiddenRows++
				continue
			}
		}
		p.stats.RowsChecked++
		row, matched = p.stats.RowsChecked, 0
		if err := p.project.Terms([]byte(k), v, emit); err != nil {
			return nil, err
		}
		if matched == len(lastSeen) {
			if maxRows > 0 && len(accepted) == maxRows {
				return nil, errVerifiedOverflow
			}
			accepted = append(accepted, k)
		}
	}
	// Allocate output for visible matches only, not historical revisions.
	if len(accepted) == 0 {
		return nil, nil
	}
	out := make([]LogEntry, len(accepted))
	for i, k := range accepted {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		out[i] = LogEntry{Key: []byte(k), Value: bytes.Clone(p.hits[k])}
	}
	return out, nil
}

// Capture memory and metadata together. File retirement is excluded only
// until handles are pinned. Losing a sidecar afterwards is just a cache miss.
func (p *probe) pin(ctx context.Context, m *Engine) ([]termTable, []termRow, error) {
	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()
		return nil, nil, os.ErrClosed
	}
	// Compaction builds outside this lock. Publishing the replacement
	// must wait for all readers of the old metadata to acquire file refs.
	m.sst.mu.RLock()
	defer m.sst.mu.RUnlock()
	p.view = termView{m.sst.snapshot.Load(), m.termEpoch}
	var metas []*SSTableMeta
	if p.view.tables != nil {
		metas = *p.view.tables
	}
	var size int
	for _, sl := range []*SkipList{m.dirty, m.active} {
		if sl != nil {
			size += sl.size
		}
	}
	mem := make([]termRow, 0, size)
	for _, sl := range []*SkipList{m.dirty, m.active} {
		if sl == nil {
			continue
		}
		for node := sl.head.Next[0]; node != nil; node = node.Next[0] {
			if len(mem)%256 == 0 {
				if err := ctx.Err(); err != nil {
					m.mu.RUnlock()
					return nil, nil, err
				}
			}
			match := node.Value != nil && sl.terms[string(node.Key)].covers(p.want)
			mem = append(mem, termRow{node.Key, node.Value, match})
		}
	}
	p.stats.MemoryRows = len(mem)
	m.mu.RUnlock()
	var tables []termTable
	for _, meta := range metas {
		if err := ctx.Err(); err != nil {
			return tables, nil, err
		}
		path := meta.Filepath
		f, err := m.sst.openRef(path)
		if err != nil {
			return tables, nil, err
		}
		tables = append(tables, termTable{meta, path, f, m.sst.getBlockIndex(path)})
	}
	return tables, mem, nil
}

// The first stripe estimates each column's density for this table.
// Subsequent stripes intersect sparse columns first. This changes only
// read order: a verified empty intersection remains empty regardless of
// unread columns, and shadowed keys are handled by scanWithMatches.
func (p *probe) masks(f io.ReaderAt, seed uint32, first int, out []uint64) bool {
	if first == 0 {
		p.columns = p.columns[:0]
		p.want.columns(func(col int) { p.columns = append(p.columns, uint8(col)) })
	}
	for i := range out {
		out[i] = ^uint64(0)
	}
	size := 8*len(out) + 4
	var buf [stripeBlocks*8 + 4]byte
	var density [128]uint16
	if f == nil {
		p.stats.FallbackBlocks += len(out)
		return false
	}
	for _, col := range p.columns {
		offset := int64(first/stripeBlocks)*128*(stripeBlocks*8+4) + int64(int(col)*size)
		n, err := f.ReadAt(buf[:size], offset)
		p.stats.IndexBytes += n
		if err != nil || termCRC(seed, offset, buf[:size-4]) != binary.LittleEndian.Uint32(buf[size-4:]) {
			p.stats.FallbackBlocks += len(out)
			return false
		}
		var live uint64
		for j := range out {
			word := binary.LittleEndian.Uint64(buf[j*8:])
			if first == 0 {
				density[col] += uint16(bits.OnesCount64(word))
			}
			out[j] &= word
			live |= out[j]
		}
		if live == 0 && first != 0 {
			return true
		}
	}
	if first == 0 && len(out) == stripeBlocks {
		slices.SortFunc(p.columns, func(a, b uint8) int { return int(density[a]) - int(density[b]) })
	}
	return true
}

func (p *probe) scan(ctx context.Context, t termTable, revision string) error {
	return p.scanWithMatches(ctx, t, revision, nil)
}

func (p *probe) scanWithMatches(ctx context.Context, t termTable, revision string, prepared []stripeMatch) error {
	if p.buffer == nil {
		p.buffer = bufio.NewReaderSize(nil, iterReadBufSize)
	}
	it := &sstableIterator{r: p.buffer}
	if t.index == nil || len(t.index.entries) == 0 {
		end, err := sstableDataEnd(t.file, t.meta)
		if err != nil {
			return err
		}
		it.dataEnd, it.meta = end, t.meta
		it.r.Reset(&readAtReader{f: t.file})
		p.stats.FallbackBlocks++
		for it.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			p.apply(it, p.anchors == nil && p.project.project(it.Key(), it.Value()).covers(p.want))
		}
		if it.Err() != nil {
			return it.Err()
		}
		if it.dataEnd > 0 && it.pos != it.dataEnd {
			return io.ErrUnexpectedEOF
		}
		return nil
	}
	var f io.ReaderAt
	if p.anchors == nil && len(prepared) == 0 {
		var owned *os.File
		f, owned = t.openTerms()
		if owned != nil {
			defer owned.Close()
		}
	}
	seed := termSeed(t.path, revision)
	blocks := t.index.entries
	// A newer row with zero matching terms still invalidates an earlier hit.
	// Force just the blocks whose key fences can hide those hits.
	shadows := make([]bool, len(blocks))
	keys := p.hits
	if p.anchors != nil {
		keys = p.anchors
	}
	for key := range keys {
		if bytes.Compare([]byte(key), t.meta.MinKey) < 0 {
			continue
		}
		i := sort.Search(len(blocks), func(i int) bool { return bytes.Compare(blocks[i].LastKey, []byte(key)) >= 0 })
		if i < len(blocks) {
			shadows[i] = true
		}
	}
	var masks [stripeBlocks]uint64
	indexed := false
	for i := range blocks {
		if err := ctx.Err(); err != nil {
			return err
		}
		if p.anchors == nil && i%stripeBlocks == 0 {
			if len(prepared) != 0 {
				stripe := &prepared[i/stripeBlocks]
				indexed, masks = stripe.indexed, stripe.rows
			} else {
				indexed = p.masks(f, seed, i, masks[:min(stripeBlocks, len(blocks)-i)])
			}
		}
		mask := masks[i%stripeBlocks]
		if p.anchors != nil {
			if !shadows[i] {
				continue
			}
			p.stats.AnchorBlocks++
		} else if indexed && mask == 0 {
			if !shadows[i] {
				p.stats.BlocksSkipped++
				continue
			}
			p.stats.ShadowBlocks++
		}
		start, end := t.index.blockExtent(i)
		if start < 0 || end <= start {
			return io.ErrUnexpectedEOF
		}
		if p.anchors == nil {
			p.stats.BlocksRead++
		}
		it.pos, it.dataEnd = start, end
		it.r.Reset(io.NewSectionReader(t.file, start, end-start))
		row := 0
		for it.Next() {
			candidate := mask&(1<<row) != 0
			if !indexed && p.anchors == nil {
				candidate = p.project.project(it.Key(), it.Value()).covers(p.want)
			}
			p.apply(it, candidate)
			row++
		}
		if it.Err() != nil {
			return it.Err()
		}
		if it.pos != end || row > SSTableBlockSize || (i < len(blocks)-1 && row != SSTableBlockSize) {
			return io.ErrUnexpectedEOF
		}
	}
	return nil
}

func (p *probe) apply(it *sstableIterator, candidate bool) {
	if p.anchors != nil {
		if _, ok := p.anchors[string(it.Key())]; ok {
			p.anchors[string(it.Key())] = it.Value()
		}
		return
	}
	if candidate && it.Value() != nil {
		p.hits[string(it.Key())] = it.Value()
	} else {
		delete(p.hits, string(it.Key()))
	}
}
