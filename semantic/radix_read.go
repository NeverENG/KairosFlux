package semantic

import (
	"context"
	"crypto/sha256"
	"strings"

	"github.com/ChronoBrew/KairosFlux/evidence"
)

// A directory is self-delimiting. A page may only refer to deeper pages,
// so malformed input cannot induce unbounded recursion.
func (c *savedColumn) restore(ctx context.Context, a evidence.Reader) (*radix, error) {
	if c.Directory == "" {
		return nil, c.expandLegacy(ctx, a)
	}
	if len(c.Pages) > 0 || c.Tokens != nil {
		return nil, evidence.ErrEvidence
	}
	c.Tokens = map[string]int{}
	var decode func(*[]string, int, [32]byte) (*radix, error)
	decode = func(stream *[]string, d int, prefix [32]byte) (*radix, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(*stream) == 0 || d > 256 {
			return nil, evidence.ErrEvidence
		}
		tag := (*stream)[0]
		*stream = (*stream)[1:]
		if tag == "" {
			return nil, nil
		}
		tag, _, err := sizedLink(tag)
		if err != nil {
			return nil, err
		}
		r := new(radix)
		if tag == ":" || strings.HasPrefix(tag, "+") {
			if d == 256 || (d%directoryBits == 0) != (tag != ":") {
				return nil, evidence.ErrEvidence
			}
			var page []string
			if tag != ":" {
				r.id = tag[1:]
				if err := readSurvey(a, r.id, &page); err != nil {
					return nil, err
				}
				if len(page) < 3 || len(page) > 127 || page[0] != ":" {
					return nil, evidence.ErrEvidence
				}
				page = page[1:]
				stream = &page
			}
			for i := range 2 {
				prefix[d/8] |= byte(i) << (7 - d%8)
				child, err := decode(stream, d+1, prefix)
				if err != nil {
					return nil, err
				}
				r.children[i] = child
				if child != nil {
					r.size += child.size
				}
			}
			if r.size <= pageCapacity || len(page) != 0 {
				return nil, evidence.ErrEvidence
			}
			return r, nil
		}
		var counts map[string]int
		if err := readSurvey(a, tag, &counts); err != nil {
			return nil, err
		}
		if len(counts) == 0 || len(counts) > pageCapacity {
			return nil, evidence.ErrEvidence
		}
		r.id = tag
		r.size = len(counts)
		r.keys = make([]string, 0, r.size)
		for k, v := range counts {
			if v <= 0 || c.Tokens[k] != 0 {
				return nil, evidence.ErrEvidence
			}
			h := sha256.Sum256([]byte(k))
			for b := range d {
				if bit(h, b) != bit(prefix, b) {
					return nil, evidence.ErrEvidence
				}
			}
			c.Tokens[k] = v
			r.keys = append(r.keys, k)
		}
		return r, nil
	}
	root := []string{"+" + c.Directory}
	return decode(&root, 0, [32]byte{})
}
