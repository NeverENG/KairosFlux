package semantic

import (
	"context"
	"crypto/sha256"
	"strconv"
	"strings"

	"github.com/ChronoBrew/KairosFlux/evidence"
)

// A sized link carries enough information to collapse a split without
// reading the sibling unless the combined leaf actually fits.
func sizedLink(tag string) (string, int, error) {
	raw, id, ok := strings.Cut(tag, "@")
	if !ok {
		return tag, 0, nil
	} // old, unsized directories
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 || len(strings.TrimPrefix(id, "+")) != 64 || (n > pageCapacity) != strings.HasPrefix(id, "+") {
		return "", 0, evidence.ErrEvidence
	}
	return id, n, nil
}

func (c *column) distinct() int {
	if c.reader != nil {
		return c.field.Distinct
	}
	return len(c.counts)
}

func (c *column) load(ctx context.Context, k string) error {
	if c.reader == nil {
		return nil
	}
	h := sha256.Sum256([]byte(k))
	return c.hydrate(ctx, c.tree, 0, [32]byte{}, &h, false)
}

// A nil route materializes a subtree (archive transfer or leaf collapse).
func (c *column) hydrate(ctx context.Context, r *radix, d int, prefix [32]byte, route *[32]byte, shrinking bool) error {
	if r == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.cold {
		if r.size > pageCapacity {
			var page []string
			if err := readSurvey(c.reader, r.id, &page); err != nil {
				return err
			}
			if len(page) < 3 || len(page) > 127 || page[0] != ":" {
				return evidence.ErrEvidence
			}
			node, err := decodeDirectory(&page, d, r.size)
			if err != nil || len(page) != 0 || node.size != r.size {
				return evidence.ErrEvidence
			}
			r.children = node.children
		} else {
			var counts map[string]int
			if err := readSurvey(c.reader, r.id, &counts); err != nil {
				return err
			}
			if len(counts) != r.size || total(counts, c.limit) < 0 {
				return evidence.ErrEvidence
			}
			for k := range counts {
				h := sha256.Sum256([]byte(k))
				for b := range d {
					if bit(h, b) != bit(prefix, b) {
						return evidence.ErrEvidence
					}
				}
			}
			for k, n := range counts {
				c.counts[k] = n
				r.keys = append(r.keys, k)
			}
		}
		r.cold = false
	}
	if r.children == [2]*radix{} {
		return nil
	}
	if d >= 256 {
		return evidence.ErrEvidence
	}
	if shrinking && r.size <= pageCapacity+1 {
		route = nil
	}
	for b, child := range r.children {
		if route != nil && bit(*route, d) != b {
			continue
		}
		p := prefix
		p[d/8] |= byte(b) << (7 - d%8)
		if err := c.hydrate(ctx, child, d+1, p, route, shrinking); err != nil {
			return err
		}
	}
	return nil
}

func decodeDirectory(page *[]string, d, limit int) (*radix, error) {
	if len(*page) == 0 || d > 256 {
		return nil, evidence.ErrEvidence
	}
	tag := (*page)[0]
	*page = (*page)[1:]
	if tag == "" {
		return nil, nil
	}
	if tag != ":" {
		id, n, err := sizedLink(tag)
		if err != nil || n == 0 || n > limit || n > pageCapacity && d%directoryBits != 0 {
			return nil, evidence.ErrEvidence
		}
		return &radix{id: strings.TrimPrefix(id, "+"), size: n, cold: true}, nil
	}
	r := new(radix)
	for b := range 2 {
		child, err := decodeDirectory(page, d+1, limit-r.size)
		if err != nil {
			return nil, err
		}
		r.children[b] = child
		if child != nil {
			r.size += child.size
		}
	}
	if r.size <= pageCapacity {
		return nil, evidence.ErrEvidence
	}
	return r, nil
}

func (s savedColumn) open(ctx context.Context, a evidence.Reader, path string, rows int) (*column, error) {
	present := total(s.Kinds, rows)
	if !valid(path) || present < 1 {
		return nil, evidence.ErrEvidence
	}
	c := &column{field: Field{Path: path, Kinds: s.Kinds, Present: present}}
	if s.Distinct != 0 {
		if len(s.Directory) != 64 || s.Distinct <= pageCapacity || s.Distinct > s.Usable || s.Usable > present || s.Tokens != nil || len(s.Pages) != 0 {
			return nil, evidence.ErrEvidence
		}
		c.field.Distinct, c.field.Usable = s.Distinct, s.Usable
		c.reader, c.limit = a, s.Usable
		c.counts = map[string]int{}
		c.tree = &radix{id: s.Directory, size: s.Distinct, cold: true}
		return c, nil
	}
	tree, err := s.restore(ctx, a)
	if err != nil {
		return nil, err
	}
	c.field.Usable = total(s.Tokens, present)
	if c.field.Usable < 0 {
		return nil, evidence.ErrEvidence
	}
	// A legacy directory has unsized child links. Rebuild all links on
	// its first edit instead of mixing unsized subtrees into a lazy root.
	if s.Directory != "" {
		tree = nil
	}
	c.counts, c.tree = s.Tokens, tree
	return c, nil
}

// Seed only the row of the posting index affected by this token, before
// either side of a relation changes. Scores already cover all other tokens.
func (x tokenIndex) seed(ctx context.Context, groups map[Family]*familyStats, domain, k string) error {
	for family, g := range groups {
		side := x.targets
		if family.Source == domain {
			side = x.queries
		}
		for path, c := range g.columns {
			if err := c.load(ctx, k); err != nil {
				return err
			}
			side.record(Endpoint{family, path}, k, c.counts[k])
		}
	}
	return nil
}

// TermCount probes one immutable Survey. A missing term in a known column
// returns zero. An unknown endpoint returns found=false. No source data or
// dependency callbacks are required.
func (m Model) TermCount(ctx context.Context, a evidence.Reader, id, snapshot string, e Endpoint, token string) (int, bool, error) {
	if a == nil || !valid(token) || !valid(e.Path) {
		return 0, false, evidence.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	var root surveyRoot
	if err := readSurvey(a, id, &root); err != nil {
		return 0, false, err
	}
	if root.Snapshot != snapshot || root.Revision != m.Revision {
		return 0, false, ErrCutMismatch
	}
	// Family blocks are published in canonical order.
	lo, hi := 0, len(root.Families)
	for lo < hi {
		if err := ctx.Err(); err != nil {
			return 0, false, err
		}
		i := lo + (hi-lo)/2
		var f savedFamily
		if err := readSurvey(a, root.Families[i], &f); err != nil {
			return 0, false, err
		}
		cmp := compareFamily(f.Family, e.Family)
		if cmp < 0 {
			lo = i + 1
			continue
		}
		if cmp > 0 {
			hi = i
			continue
		}
		saved, ok := f.Columns[e.Path]
		if !ok {
			break
		}
		col, err := saved.open(ctx, a, e.Path, f.Rows)
		if err != nil {
			return 0, false, err
		}
		if err := col.load(ctx, token); err != nil {
			return 0, false, err
		}
		return col.counts[token], true, nil
	}
	return 0, false, nil
}
