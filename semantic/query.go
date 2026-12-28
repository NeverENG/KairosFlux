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
	if q.family == nil || c.reader == nil || len(tokens) < blockWidth {
		return out, q.pages.Execute(ctx, len(tokens), visit)
	}
	type miss struct {
		start int
		key   [32]byte
	}
	pending := make([]miss, 0, len(tokens)/blockWidth)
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
		pending = append(pending, miss{i, key})
	}
	full := len(pending) * blockWidth
	err := q.pages.Execute(ctx, full+len(tokens)-i, func(j int) (bool, error) {
		if j >= full {
			return visit(i + j - full)
		}
		return visit(pending[j/blockWidth].start + j%blockWidth)
	})
	if err != nil {
		return nil, err
	}
	for _, m := range pending {
		b := &answerBlock{key: m.key, counts: [blockWidth]int(out[m.start : m.start+blockWidth])}
		q.family.blocks[m.key[0]%blockSlots].Store(b)
	}
	return out, nil
}
