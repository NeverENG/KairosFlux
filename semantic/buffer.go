package semantic

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"strings"

	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/immutable"
	"github.com/ChronoBrew/KairosFlux/internal/pagepool"
)

const (
	rootPage      = "survey.root"
	familyPage    = "survey.family"
	directoryPage = "survey.directory"
	histogramPage = "survey.counts"
)

// Queries borrow immutable decoded pages. Mutable surveys copy a directory
// before editing it; the pool never owns a dirty page or a version pointer.
type probe struct {
	reader evidence.Reader
	pages  pagepool.Handle
	missed bool
	family *queryFamily
}

func newProbe(a evidence.Reader) probe { return probe{reader: a, pages: pagepool.From(a)} }

func fetch[T any](ctx context.Context, q *probe, kind, id string, decode func([]byte) (*T, int64, error)) (*T, error) {
	if len(id) != 64 {
		return nil, evidence.ErrEvidence
	}
	v, err := q.pages.Get(ctx, kind, id, func() (any, int64, error) {
		q.missed = true
		raw, err := immutable.ReadView(q.reader, SurveyBlockKey(id), 1, id)
		if err != nil {
			return nil, 0, err
		}
		return decode(raw)
	})
	if err != nil {
		return nil, err
	}
	return v.(*T), nil
}
func descriptor[T any](raw []byte) (*T, int64, error) {
	v := new(T)
	if json.Unmarshal(raw, v) != nil {
		return nil, 0, evidence.ErrEvidence
	}
	return v, 512 + int64(len(raw))*12, nil
}
func decodeBranch(raw []byte) (*radix, int64, error) {
	page, err := directoryTags(raw)
	if err != nil || len(page) < 3 || len(page) > 127 || page[0] != ":" {
		return nil, 0, evidence.ErrEvidence
	}
	nodes := len(page)
	r, err := decodeDirectory(&page, make([]radix, nodes), 0, int(^uint(0)>>1))
	if err != nil || len(page) != 0 {
		return nil, 0, evidence.ErrEvidence
	}
	return r, int64(len(raw)) + 128*int64(nodes), nil
}
func (r *radix) private() *radix {
	if r == nil {
		return nil
	}
	copy := *r
	for b, child := range r.children {
		copy.children[b] = child.private()
	}
	return &copy
}

type histogram struct {
	counts   map[string]int
	min, max [32]byte
	sum      int
}

func decodeHistogram(raw []byte) (*histogram, int64, error) {
	h := histogram{counts: plainCounts(string(raw))}
	if h.counts == nil && json.Unmarshal(raw, &h.counts) != nil {
		return nil, 0, evidence.ErrEvidence
	}
	if len(h.counts) == 0 || len(h.counts) > pageCapacity {
		return nil, 0, evidence.ErrEvidence
	}
	h.sum = total(h.counts, int(^uint(0)>>1))
	if h.sum < 0 {
		return nil, 0, evidence.ErrEvidence
	}
	first := true
	for k := range h.counts {
		d := sha256.Sum256([]byte(k))
		if first || bytes.Compare(d[:], h.min[:]) < 0 {
			h.min = d
		}
		if first || bytes.Compare(d[:], h.max[:]) > 0 {
			h.max = d
		}
		first = false
	}
	return &h, 512 + int64(len(raw)) + int64(len(h.counts))*80, nil
}
func samePrefix(a, b [32]byte, d int) bool {
	n := d / 8
	return bytes.Equal(a[:n], b[:n]) && (d%8 == 0 || (a[n]^b[n])>>(8-d%8) == 0)
}
func (q *probe) leaf(ctx context.Context, r *radix, d int, h [32]byte, limit int) (*histogram, error) {
	v, err := fetch(ctx, q, histogramPage, r.id, decodeHistogram)
	if err != nil {
		return nil, err
	}
	// The same leaf can live under different prefixes in successive cuts.
	// Both endpoints being inside a prefix proves every digest is inside.
	if len(v.counts) != r.size || v.sum > limit || !samePrefix(v.min, h, d) || !samePrefix(v.max, h, d) {
		return nil, evidence.ErrEvidence
	}
	return v, nil
}
func (q *probe) lookup(ctx context.Context, col *column, token string) (int, error) {
	if col.reader == nil {
		return col.counts[token], nil
	}
	h := sha256.Sum256([]byte(token))
	r := col.tree
	for d := 0; r != nil; d++ {
		if r.size <= pageCapacity {
			v, err := q.leaf(ctx, r, d, h, col.limit)
			if err != nil {
				return 0, err
			}
			return v.counts[token], nil
		}
		if d >= 256 {
			return 0, evidence.ErrEvidence
		}
		if r.cold {
			node, err := fetch(ctx, q, directoryPage, r.id, decodeBranch)
			if err != nil {
				return 0, err
			}
			if node.size != r.size || d%directoryBits != 0 {
				return 0, evidence.ErrEvidence
			}
			r = node
		}
		r = r.children[bit(h, d)]
	}
	return 0, nil
}

// ForgetSurveyBlock is called inside the retirement barrier. Maintenance
// traversals always use the authoritative archive, bypassing the pool.
func ForgetSurveyBlock(h pagepool.Handle, key string) {
	id, ok := strings.CutPrefix(key, surveyPrefix)
	if !ok {
		return
	}
	for _, kind := range [...]string{rootPage, familyPage, directoryPage, histogramPage} {
		h.Forget(kind, id)
	}
}

// releasePages drops only sealed working copies. The next delta seeds the
// affected postings from the new root, retaining cross-column scores.
func (s *Survey) releasePages(a evidence.Archive) {
	if pagepool.From(a).Pool == nil {
		return
	}
	for _, g := range s.groups {
		for _, c := range g.columns {
			r := c.tree
			if r == nil || r.size <= pageCapacity || r.id == "" {
				continue
			}
			c.reader, c.limit = a, c.field.Usable
			c.field.Distinct = r.size
			c.tree = &radix{id: r.id, size: r.size, cold: true}
			c.counts, c.before = make(map[string]int), nil
			s.lazy = true
		}
	}
	if s.lazy {
		s.index.queries, s.index.targets = make(postings), make(postings)
	}
}
