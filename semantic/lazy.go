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
		q := newProbe(c.reader)
		if r.size > pageCapacity {
			node, err := fetch(ctx, &q, directoryPage, r.id, decodeBranch)
			if err != nil {
				return err
			}
			if node.size != r.size || d%directoryBits != 0 {
				return evidence.ErrEvidence
			}
			r.children = node.private().children
		} else {
			leaf, err := q.leaf(ctx, r, d, prefix, c.limit)
			if err != nil {
				return err
			}
			for k, n := range leaf.counts {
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

// One contiguous allocation per immutable directory. The number of
// remaining tags gives each node its own slot, including empty links.
func decodeDirectory(page *[]string, nodes []radix, d, limit int) (*radix, error) {
	if len(*page) == 0 || d > 256 {
		return nil, evidence.ErrEvidence
	}
	tag := (*page)[0]
	*page = (*page)[1:]
	if tag == "" {
		return nil, nil
	}
	r := &nodes[len(*page)]
	if tag != ":" {
		id, n, err := sizedLink(tag)
		if err != nil || n == 0 || n > limit || n > pageCapacity && d%directoryBits != 0 {
			return nil, evidence.ErrEvidence
		}
		r.id, r.size, r.cold = strings.TrimPrefix(id, "+"), n, true
		return r, nil
	}
	for b := range 2 {
		child, err := decodeDirectory(page, nodes, d+1, limit-r.size)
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

// TermCount returns zero for an absent term, and found=false for a
// missing column. It never opens a snapshot or invokes business rules.
func (m Model) TermCount(ctx context.Context, a evidence.Reader, id, snapshot string, e Endpoint, token string) (int, bool, error) {
	if !valid(token) {
		return 0, false, evidence.ErrInvalid
	}
	q := newProbe(a)
	col, err := m.lookupColumn(ctx, &q, id, snapshot, e)
	if err != nil || col == nil {
		return 0, false, err
	}
	n, err := q.lookup(ctx, col, token)
	return n, err == nil, err
}

// TermCounts resolves the descriptor once and returns counts in input
// order. Lookahead is bounded to the requested cut and joined on return.
func (m Model) TermCounts(ctx context.Context, a evidence.Reader, id, snapshot string, e Endpoint, tokens []string) ([]int, bool, error) {
	for _, k := range tokens {
		if !valid(k) {
			return nil, false, evidence.ErrInvalid
		}
	}
	q := newProbe(a)
	col, err := m.lookupColumn(ctx, &q, id, snapshot, e)
	if err != nil || col == nil {
		return nil, false, err
	}
	values, err := q.counts(ctx, col, tokens)
	if err != nil {
		return nil, false, err
	}
	return values, true, nil
}

func (m Model) lookupColumn(ctx context.Context, q *probe, id, snapshot string, e Endpoint) (*column, error) {
	if q.reader == nil || !valid(e.Path) {
		return nil, evidence.ErrInvalid
	}
	root, err := fetch(ctx, q, rootPage, id, descriptor[surveyRoot])
	if err != nil {
		return nil, err
	}
	if root.Snapshot != snapshot || root.Revision != m.Revision {
		return nil, ErrCutMismatch
	}
	lo, hi := 0, len(root.Families)
	for lo < hi {
		i := lo + (hi-lo)/2
		f, err := fetch(ctx, q, familyPage, root.Families[i], decodeFamily)
		if err != nil {
			return nil, err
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
		if q.pages.Pool != nil {
			q.family = f
		}
		return saved.open(ctx, q.reader, e.Path, f.Rows)
	}
	return nil, nil
}
