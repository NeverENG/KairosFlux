package semantic

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"sync/atomic"
)

// The family digest binds all column roots and limits. Keeping derived
// answers inside its charged descriptor gives them the same lifetime,
// including eviction and retirement, without a second invalidation index.
const blockWidth = 8
const blockSlots = 32

type answerBlock struct {
	key    [32]byte
	counts [blockWidth]int
}

type queryFamily struct {
	*savedFamily
	blocks [blockSlots]atomic.Pointer[answerBlock]
	misses atomic.Uint64
	active atomic.Pointer[coldBatch]
}

func decodeFamily(raw []byte) (*queryFamily, int64, error) {
	f, charge, err := descriptor[savedFamily](raw)
	if err != nil {
		return nil, 0, err
	}
	q := &queryFamily{savedFamily: f}
	return q, charge + int64(len(q.blocks))*128, nil
}

// Length framing keeps token boundaries and the field path unambiguous.
func blockKey(path string, tokens []string) (key [32]byte) {
	h := sha256.New()
	add := func(s string) {
		var n [8]byte
		binary.LittleEndian.PutUint64(n[:], uint64(len(s)))
		h.Write(n[:])
		h.Write([]byte(s))
	}
	add(path)
	for _, k := range tokens {
		add(k)
	}
	h.Sum(key[:0])
	return key
}

// After eight consecutive all-miss batches, sample two adjacent batches
// per sixteen. The first can populate an empty slot, the next can hit it.
func (f *queryFamily) bypass() bool {
	if f.misses.Load() < 8 {
		return false
	}
	return f.misses.Add(1)%16 >= 2
}

// Only one batch per descriptor can own the cold path. Unrelated requests
// never queue behind it. The digest includes any unaligned tail.
type coldBatch struct {
	key    [32]byte
	done   chan struct{}
	result []int
}

func (f *queryFamily) cold(ctx context.Context, key [32]byte, out []int, run func() error) error {
	flight := &coldBatch{key: key, done: make(chan struct{})}
	if !f.active.CompareAndSwap(nil, flight) {
		if other := f.active.Load(); other != nil && other.key == key {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-other.done:
				if other.result != nil {
					copy(out, other.result)
					return nil
				}
			}
		}
		return run()
	}
	defer func() { f.active.Store(nil); close(flight.done) }()
	if err := run(); err != nil {
		return err
	}
	flight.result = append([]int(nil), out...)
	if f.misses.Load() < 8 {
		f.misses.Add(1)
	}
	return nil
}

// Compact only the unresolved paths into the existing adaptive executor.
// A collision replaces a hint, never a result for a different question.
func (q *probe) counts(ctx context.Context, c *column, tokens []string) ([]int, error) {
	out := make([]int, len(tokens))
	visit := func(i int) (bool, error) {
		local := probe{reader: q.reader, pages: q.pages}
		n, err := local.lookup(ctx, c, tokens[i])
		out[i] = n
		return local.missed, err
	}
	if q.family == nil || c.reader == nil || len(tokens) < blockWidth || q.family.bypass() {
		return out, q.pages.Execute(ctx, len(tokens), visit)
	}
	type miss struct {
		start int
		key   [32]byte
	}
	var pending []miss
	i := 0
	for ; i+blockWidth <= len(tokens); i += blockWidth {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		key := blockKey(c.field.Path, tokens[i:i+blockWidth])
		b := q.family.blocks[key[0]%blockSlots].Load()
		if b != nil && b.key == key {
			copy(out[i:], b.counts[:])
			continue
		}
		if pending == nil {
			pending = make([]miss, 0, len(tokens)/blockWidth)
		}
		pending = append(pending, miss{i, key})
	}
	full := len(pending) * blockWidth
	if full == i {
		err := q.family.cold(ctx, blockKey(c.field.Path, tokens), out, func() error {
			return q.pages.Execute(ctx, len(tokens), visit)
		})
		if err != nil {
			return nil, err
		}
	} else {
		if q.family.misses.Load() != 0 {
			q.family.misses.Store(0)
		}
		if full == 0 && i == len(tokens) {
			return out, ctx.Err()
		}
		err := q.pages.Execute(ctx, full+len(tokens)-i, func(j int) (bool, error) {
			if j >= full {
				return visit(i + j - full)
			}
			return visit(pending[j/blockWidth].start + j%blockWidth)
		})
		if err != nil {
			return nil, err
		}
	}
	for _, m := range pending {
		b := &answerBlock{key: m.key, counts: [blockWidth]int(out[m.start : m.start+blockWidth])}
		q.family.blocks[m.key[0]%blockSlots].Store(b)
	}
	return out, nil
}
