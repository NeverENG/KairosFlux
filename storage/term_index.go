package storage

import (
	"crypto/sha256"
	"encoding/binary"
	"hash/crc32"
	"io"
	"math/bits"
	"os"
	"path/filepath"
)

// Projection is deterministic, concurrent and read-only. Change Revision
// whenever tokenization changes. A projection error keeps a row unprunable.
type Projection struct {
	Revision string
	// PartitionBytes reserves the first query argument for an exact physical
	// key prefix. All anchors must share that prefix. Zero keeps flat queries.
	// Include this choice in Revision to invalidate old stripes.
	PartitionBytes int
	// Optional visibility join. Anchors resolve against the same pinned view
	// as their candidates. An absent or tombstoned anchor is passed as nil.
	Anchor  func(key []byte) string
	Visible func(key, value, anchor []byte) (bool, error)
	Terms   func(key, value []byte, emit func(string)) error
	// Target optionally inverts a single-target Anchor. A true result asserts
	// that all other keys under this anchor are invisible without error.
	// False falls back to Visible on each candidate. A target must still
	// pass both Visible and exact term verification.
	Target func(anchorKey string, anchor []byte) (string, bool)
}

func (p Projection) enabled() bool {
	return p.PartitionBytes >= 0 && p.Revision != "" && p.Terms != nil && (p.Anchor == nil) == (p.Visible == nil)
}

// The same 128 bits are row-major in memory and column-major on disk.
// A positive is only a candidate. Never use a signature as proof of equality.
type signature [2]uint64

func (s *signature) add(term string) {
	h := sha256.Sum256([]byte(term))
	for _, b := range h[:5] {
		s[(b>>6)&1] |= 1 << (b & 63)
	}
}

func (s signature) covers(q signature) bool { return s[0]&q[0] == q[0] && s[1]&q[1] == q[1] }

func (s signature) columns(visit func(int)) {
	for i, word := range s {
		for word != 0 {
			visit(i*64 + bits.TrailingZeros64(word))
			word &= word - 1
		}
	}
}

func (p Projection) project(k, v []byte) (s signature) {
	if v != nil && p.enabled() && p.Terms(k, v, s.add) != nil {
		return signature{^uint64(0), ^uint64(0)}
	}
	if n := p.PartitionBytes; n > 0 && len(k) >= n && s != (signature{}) {
		s.add(string(k[:n]))
	}
	return s
}

func (sl *SkipList) record(key []byte, s signature) {
	if sl.terms == nil {
		sl.terms = map[string]signature{}
	}
	sl.terms[string(key)] = s
}

const (
	stripeBlocks = 64
	termSuffix   = ".terms"
	inlineMarker = "KFT1"
)

// Each of 128 columns has one mask per block followed by a CRC.
func stripeBytesFor(blocks int) int64 { return 128 * (8*int64(blocks) + 4) }

// Each stripe is at most 4096 rows. The last stripe only stores the actual
// number of blocks. Each column has its own checksum bound to file, projection
// and offset, so probes never have to read unrelated columns to trust a miss.
type termWriter struct {
	seals          stripeSeals
	skipSeals      bool
	inline         bool
	inlineOffset   int64
	publishedBytes int64 // separate file only, inline bytes are already counted in the main table
	p              Projection
	path           string
	f              *os.File
	seed           uint32
	offset         int64
	rows           int
	lanes          [128][stripeBlocks]uint64
}

func termSeed(path, revision string) uint32 {
	return crc32.ChecksumIEEE([]byte("KFT1\x00" + filepath.Base(path) + "\x00" + revision))
}
func termCRC(seed uint32, off int64, data []byte) uint32 {
	var pos [8]byte
	binary.LittleEndian.PutUint64(pos[:], uint64(off))
	return crc32.Update(crc32.Update(seed, crc32.IEEETable, pos[:]), crc32.IEEETable, data)
}

// A small table needed to release blocked writers can carry its complete
// stripe in the main file. Larger outputs still stream to a separate file.
func (ss *SSTable) l0Terms(path string, rows int, pressure bool) *termWriter {
	if pressure && rows <= stripeBlocks*SSTableBlockSize && ss.projection.enabled() {
		return &termWriter{p: ss.projection, inline: true, seed: termSeed(path, ss.projection.Revision)}
	}
	w := ss.newTerms(path)
	if w != nil && rows < stripeRows {
		w.skipSeals = true
	}
	return w
}

func (ss *SSTable) newTerms(path string) *termWriter {
	if !ss.projection.enabled() {
		return nil
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".terms-*")
	if err != nil {
		return nil
	}
	return &termWriter{p: ss.projection, path: path + termSuffix, f: f, seed: termSeed(path, ss.projection.Revision)}
}

func (w *termWriter) abort() {
	if w != nil && w.f != nil {
		w.f.Close()
		os.Remove(w.f.Name())
		w.f = nil
	}
}

func (w *termWriter) observe(k, v []byte, prepared map[string]signature) {
	if w == nil || (!w.inline && w.f == nil) {
		return
	}
	if !w.inline && !w.skipSeals {
		w.seals.row(k, v)
	}
	sig, ok := prepared[string(k)]
	if !ok {
		sig = w.p.project(k, v)
	}
	w.add(sig)
}

func (w *termWriter) add(sig signature) {
	sig.columns(func(i int) { w.lanes[i][w.rows/SSTableBlockSize] |= 1 << (w.rows % SSTableBlockSize) })
	w.rows++
	if !w.inline && w.rows == stripeBlocks*SSTableBlockSize {
		w.flush()
	}
}

func (w *termWriter) stripe() []byte {
	n := (w.rows + SSTableBlockSize - 1) / SSTableBlockSize
	size := n*8 + 4
	buf := make([]byte, len(w.lanes)*size)
	for i := range w.lanes {
		b := buf[i*size : (i+1)*size]
		for j, x := range w.lanes[i][:n] {
			binary.LittleEndian.PutUint64(b[8*j:], x)
		}
		binary.LittleEndian.PutUint32(b[size-4:], termCRC(w.seed, w.offset+int64(i*size), b[:size-4]))
	}
	return buf
}

// The existing block count delimits the directory. Bloom and footer stay
// at the end so older readers skip the stripe and reproject from rows.
func (w *termWriter) writeInline(dst io.Writer, offset int64) error {
	if _, err := io.WriteString(dst, inlineMarker); err != nil {
		return err
	}
	w.inlineOffset = offset + int64(len(inlineMarker))
	_, err := dst.Write(w.stripe())
	return err
}

func (w *termWriter) flush() {
	if w.rows == 0 {
		return
	}
	w.writeStripe(w.stripe(), w.rows == stripeRows)
	w.rows = 0
	clear(w.lanes[:])
}

func (w *termWriter) writeStripe(buf []byte, full bool) {
	if full && w.seals.h != nil {
		sum := w.seals.sum(w.p.Revision, buf)
		w.seals.sums = append(w.seals.sums, sum[:]...)
		w.seals.h.Reset()
	}
	if _, err := w.f.Write(buf); err != nil {
		w.abort()
		return
	}
	w.offset += int64(len(buf))
}

// syncTable overlaps independent data and index barriers. The index is
// disposable, but a failed main barrier must leave both names unpublished.
// Always join the worker before cleanup, including on a main-file error.
func syncTable(file *pendingTable, w *termWriter) error {
	if w == nil || w.f == nil {
		return file.Sync()
	}
	w.flush()
	w.finishSeals()
	if w.f == nil {
		return file.Sync()
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if w.f.Sync() != nil || w.f.Close() != nil {
			w.abort()
		}
	}()
	err := file.Sync()
	<-done
	return err
}

// publish is called only after syncTable and the main file rename.
func (w *termWriter) publish() {
	if w != nil && w.f != nil && os.Rename(w.f.Name(), w.path) == nil {
		w.publishedBytes = w.offset
		w.f = nil
	}
}
