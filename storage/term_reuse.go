package storage

import (
	"crypto/sha256"
	"encoding/binary"
	"hash"
	"os"
)

const (
	stripeRows      = stripeBlocks * SSTableBlockSize
	sealMarker      = "KFS1"
	sealFooter      = 8
	maxPendingTerms = 4 << 20
)

// A seal binds the exact ordered, length-framed rows to their projection
// revision and encoded columns. Only complete stripes receive seals. Existing
// probes stop at the last column and never need to read this optional tail.
type stripeSeals struct {
	h      hash.Hash
	header [8]byte
	sums   []byte
}

func (s *stripeSeals) row(k, v []byte) {
	if s.h == nil {
		s.h = sha256.New()
	}
	binary.BigEndian.PutUint32(s.header[:], uint32(len(k)))
	size := uint32(len(v))
	if v == nil {
		size = tombstoneValLen
	}
	binary.BigEndian.PutUint32(s.header[4:], size)
	s.h.Write(s.header[:])
	s.h.Write(k)
	s.h.Write(v)
}

func (s *stripeSeals) sum(revision string, columns []byte) [sha256.Size]byte {
	var rows, result [sha256.Size]byte
	s.h.Sum(rows[:0])
	h := sha256.New()
	h.Write(rows[:])
	h.Write(columns)
	h.Write([]byte(revision))
	h.Sum(result[:0])
	return result
}

func (w *termWriter) finishSeals() {
	if w.f == nil || len(w.seals.sums) == 0 {
		return
	}
	b := binary.LittleEndian.AppendUint32(w.seals.sums, uint32(len(w.seals.sums)/sha256.Size))
	b = append(b, sealMarker...)
	if _, err := w.f.Write(b); err != nil {
		w.abort()
		return
	}
	w.offset += int64(len(b))
}

// Hold only one candidate stripe. A gap, interleaved winner or large value
// immediately drains the prefix through the normal projection. The iterator
// gives each output row its own stable key and value.
type termMerge struct {
	w                   *termWriter
	pending             []LogEntry
	size, source, start int
	columns             []byte
	input               stripeSeals // independent of a partially filled output stripe
}

func (m *termMerge) observe(files []*SSTableMeta, source, row int, k, v []byte) {
	w := m.w
	if w == nil || w.f == nil {
		return
	}
	if len(m.pending) > 0 && (source != m.source || row != m.start+len(m.pending)) {
		// A new source can start an intact stripe on this very row.
		m.drain()
	}
	if len(m.pending) == 0 {
		// Each physical row needs at least two uint32 lengths.
		if row%stripeRows != 0 || files[source].Size < 8*stripeRows {
			w.observe(k, v, nil)
			return
		}
		m.source, m.start = source, row
	}
	if len(k)+len(v) > maxPendingTerms-m.size {
		m.drain()
		w.observe(k, v, nil)
		return
	}
	if m.pending == nil {
		m.pending = make([]LogEntry, 0, stripeRows)
	}
	m.pending = append(m.pending, LogEntry{k, v})
	m.size += len(k) + len(v)
	if len(m.pending) < stripeRows {
		return
	}
	// Aligned output can use the input digest as its own. Otherwise verify
	// against a separate digest before modifying either output stripe.
	rows := &w.seals
	if w.rows != 0 {
		rows = &m.input
	}
	for _, r := range m.pending {
		rows.row(r.Key, r.Value)
	}
	ok := m.verify(files[source].Filepath, rows)
	if rows == &m.input {
		rows.h.Reset()
	}
	if !ok {
		if w.rows != 0 {
			m.drain()
			return
		}
		// Rows are already in the output digest. Only rebuild their signatures.
		for _, r := range m.pending {
			w.add(w.p.project(r.Key, r.Value))
		}
	} else {
		if w.rows == 0 {
			m.copyAligned()
		} else {
			split := stripeRows - w.rows
			m.copySpan(0, split)
			if w.f != nil {
				m.copySpan(split, stripeRows)
			}
		}
		if w.f != nil {
			compactionTermReuse.Add(stripeRows)
		}
	}
	m.reset()
}

func (m *termMerge) reset() {
	clear(m.pending)
	m.pending = m.pending[:0]
	m.size = 0
}

func (m *termMerge) drain() {
	for _, r := range m.pending {
		m.w.observe(r.Key, r.Value, nil)
	}
	m.reset()
}

func (m *termMerge) verify(path string, rows *stripeSeals) bool {
	f, err := os.Open(path + termSuffix)
	if err != nil {
		return false
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || st.Size() < sealFooter {
		return false
	}
	read := func(dst []byte, off int64) bool {
		n, err := f.ReadAt(dst, off)
		compactionTermReads.Add(int64(n))
		return err == nil
	}
	var footer [sealFooter]byte
	end := st.Size() - sealFooter
	if !read(footer[:], end) || string(footer[4:]) != sealMarker {
		return false
	}
	count := int64(binary.LittleEndian.Uint32(footer[:]))
	dir := end - count*sha256.Size
	size := stripeBytesFor(stripeBlocks)
	idx := int64(m.start / stripeRows)
	if idx >= count || dir < count*size || dir > (count+1)*size {
		return false
	}
	var expected [sha256.Size]byte
	if !read(expected[:], dir+idx*sha256.Size) {
		return false
	}
	if m.columns == nil {
		m.columns = make([]byte, size)
	}
	if !read(m.columns, idx*size) {
		return false
	}
	return rows.sum(m.w.p.Revision, m.columns) == expected
}

const sealedColumnWidth = stripeBlocks*8 + 4

func (m *termMerge) copyAligned() {
	w := m.w
	// The seal covered the original CRCs too. Rebind each mask to its
	// new file and offset, then seal the output for the next level.
	const width = sealedColumnWidth
	for i := 0; i < len(m.columns); i += width {
		mask := m.columns[i : i+width-4]
		binary.LittleEndian.PutUint32(m.columns[i+width-4:], termCRC(w.seed, w.offset+int64(i), mask))
	}
	w.writeStripe(m.columns, true)
}

// copySpan appends [first,last) from a verified input. Each call ends at
// either an input or output boundary. Rebuild the row digest in output
// order so the next compaction can verify this new stripe independently.
func (m *termMerge) copySpan(first, last int) {
	w := m.w
	for _, r := range m.pending[first:last] {
		w.seals.row(r.Key, r.Value)
	}
	for col := range w.lanes {
		start := col * sealedColumnWidth
		appendMasks(&w.lanes[col], w.rows, m.columns[start:start+stripeBlocks*8], first, last)
	}
	w.rows += last - first
	if w.rows == stripeRows {
		w.flush()
	}
}

// Copy one contiguous bit range into unused bits of the destination.
// A source and destination word may end at different positions.
func appendMasks(dst *[stripeBlocks]uint64, at int, src []byte, first, last int) {
	for first < last {
		in, out := first%64, at%64
		n := min(64-in, 64-out, last-first)
		bits := binary.LittleEndian.Uint64(src[first/64*8:]) >> in
		dst[at/64] |= (bits & ((uint64(1) << n) - 1)) << out
		first += n
		at += n
	}
}
