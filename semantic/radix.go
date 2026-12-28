package semantic

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"slices"
	"strconv"

	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/immutable"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

// Pack six binary levels per immutable directory. Leaves retain the original
// exact histogram encoding. Blank IDs on the in-memory spine mean dirty.
const directoryBits = 6

type radix struct {
	cold     bool
	id       string
	children [2]*radix
	keys     []string
	size     int
}

func bit(h [32]byte, d int) int { return int(h[d/8]>>(7-d%8)) & 1 }

func (c *column) setCount(k string, n int) {
	if c.reader != nil {
		if n == 0 && c.counts[k] != 0 {
			c.field.Distinct--
		} else if n != 0 && c.counts[k] == 0 {
			c.field.Distinct++
		}
	}
	if c.tree != nil {
		if c.before == nil {
			c.before = map[string]int{}
		}
		if _, ok := c.before[k]; !ok {
			c.before[k] = c.counts[k]
		}
	}
	if n == 0 {
		delete(c.counts, k)
	} else {
		c.counts[k] = n
	}
}

// Only the final membership matters. Removing and re-adding an unchanged
// attribute during a row replacement leaves its path untouched.
func (r *radix) edit(k string, h [32]byte, depth, delta int) {
	r.id = ""
	r.size += delta
	if r.children == [2]*radix{} {
		if delta > 0 {
			r.keys = append(r.keys, k)
		}
		if delta < 0 {
			i := slices.Index(r.keys, k)
			r.keys = slices.Delete(r.keys, i, i+1)
		}
		return
	}
	b := bit(h, depth)
	if r.children[b] == nil {
		r.children[b] = new(radix)
	}
	child := r.children[b]
	child.edit(k, h, depth+1, delta)
	if child.size == 0 {
		r.children[b] = nil
	}
	if r.size <= pageCapacity {
		for _, x := range r.children {
			if x != nil {
				r.keys = append(r.keys, x.keys...)
			}
		}
		r.children = [2]*radix{}
	}
}

type rankedToken struct {
	digest [32]byte
	token  string
}

func buildRadix(entries []rankedToken, depth int) *radix {
	if len(entries) == 0 {
		return nil
	}
	r := &radix{size: len(entries)}
	if len(entries) <= pageCapacity || depth == 256 {
		r.keys = make([]string, len(entries))
		for i, e := range entries {
			r.keys[i] = e.token
		}
		return r
	}
	i := 0
	for j := range entries {
		if bit(entries[j].digest, depth) == 0 {
			entries[i], entries[j] = entries[j], entries[i]
			i++
		}
	}
	r.children = [2]*radix{buildRadix(entries[:i], depth+1), buildRadix(entries[i:], depth+1)}
	return r
}

type pageWriter struct {
	ctx    context.Context
	a      evidence.Archive
	counts map[string]int
	batch  []immutable.Record
}

func (w *pageWriter) flush() error {
	err := immutable.PutAll(w.ctx, w.a, "semantic-survey", w.batch)
	w.batch = w.batch[:0]
	return err
}
func (w *pageWriter) put(r *radix, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	r.id = temporal.HashPayload(data)
	w.batch = append(w.batch, immutable.Record{Key: surveyPrefix + r.id, Hash: r.id, Data: data})
	if len(w.batch) == immutable.BatchSize {
		return w.flush()
	}
	return nil
}

// Preorder encoding: ":" forks, "" skips an empty child, "+" points
// to the next directory and a bare digest names a histogram leaf.
func (w *pageWriter) encode(r *radix, depth int, out *[]string) error {
	if r == nil {
		*out = append(*out, "")
		return nil
	}
	if r.cold || r.size <= pageCapacity {
		if r.id == "" {
			counts := make(map[string]int, r.size)
			for _, k := range r.keys {
				counts[k] = w.counts[k]
			}
			if err := w.put(r, counts); err != nil {
				return err
			}
		}
		tag := r.id
		if r.size > pageCapacity {
			tag = "+" + tag
		}
		*out = append(*out, strconv.Itoa(r.size)+"@"+tag)
		return nil
	}
	if depth >= 256 {
		return evidence.ErrEvidence
	}
	if r.children == [2]*radix{} {
		entries := make([]rankedToken, len(r.keys))
		for i, k := range r.keys {
			entries[i] = rankedToken{sha256.Sum256([]byte(k)), k}
		}
		*r = *buildRadix(entries, depth)
	}
	if depth%directoryBits == 0 {
		if r.id == "" {
			if err := w.ctx.Err(); err != nil {
				return err
			}
			var page []string
			if err := w.fork(r, depth, &page); err != nil {
				return err
			}
			if err := w.put(r, page); err != nil {
				return err
			}
		}
		*out = append(*out, strconv.Itoa(r.size)+"@+"+r.id)
		return nil
	}
	return w.fork(r, depth, out)
}
func (w *pageWriter) fork(r *radix, depth int, out *[]string) error {
	*out = append(*out, ":")
	for _, child := range r.children {
		if err := w.encode(child, depth+1, out); err != nil {
			return err
		}
	}
	return nil
}

func (c *column) persist(ctx context.Context, a evidence.Archive) (savedColumn, error) {
	col := savedColumn{Kinds: c.field.Kinds}
	if c.distinct() <= pageCapacity {
		if c.reader != nil {
			if err := c.hydrate(ctx, c.tree, 0, [32]byte{}, nil, false); err != nil {
				return savedColumn{}, err
			}
			c.reader = nil
		}
		c.tree, c.before = nil, nil
		col.Tokens = c.counts
		return col, nil
	}
	if c.tree == nil {
		entries := make([]rankedToken, 0, len(c.counts))
		for k := range c.counts {
			if len(entries)%4096 == 0 && ctx.Err() != nil {
				return savedColumn{}, ctx.Err()
			}
			entries = append(entries, rankedToken{sha256.Sum256([]byte(k)), k})
		}
		c.tree = buildRadix(entries, 0)
	} else {
		for k, old := range c.before {
			n := c.counts[k]
			if n == old {
				continue
			}
			delta := 0
			if old == 0 {
				delta = 1
			} else if n == 0 {
				delta = -1
			}
			h := sha256.Sum256([]byte(k))
			if delta < 0 && c.reader != nil {
				if err := c.hydrate(ctx, c.tree, 0, [32]byte{}, &h, true); err != nil {
					return savedColumn{}, err
				}
			}
			c.tree.edit(k, h, 0, delta)
			delete(c.before, k)
		}
	}
	c.before = nil
	w := pageWriter{ctx: ctx, a: a, counts: c.counts, batch: make([]immutable.Record, 0, immutable.BatchSize)}
	var root []string
	err := w.encode(c.tree, 0, &root)
	if err == nil {
		err = w.flush()
	}
	if err != nil {
		c.tree.discardWrites()
		return savedColumn{}, err
	}
	col.Directory = c.tree.id
	col.Distinct, col.Usable = c.distinct(), c.field.Usable
	return col, nil
}

func (r *radix) discardWrites() {
	if r == nil || r.cold {
		return
	}
	r.id = ""
	for _, child := range r.children {
		child.discardWrites()
	}
}
