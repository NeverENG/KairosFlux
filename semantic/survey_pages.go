package semantic

import (
	"context"

	"github.com/ChronoBrew/KairosFlux/evidence"
)

const pageCapacity = 128

func (c *savedColumn) expandLegacy(ctx context.Context, a evidence.Reader) error {
	if len(c.Pages) == 0 {
		return nil
	}
	if c.Tokens != nil {
		return evidence.ErrEvidence
	}
	c.Tokens = make(map[string]int)
	for _, id := range c.Pages {
		if err := ctx.Err(); err != nil {
			return err
		}
		var counts map[string]int
		if err := readSurvey(a, id, &counts); err != nil {
			return err
		}
		if len(counts) == 0 || len(counts) > pageCapacity {
			return evidence.ErrEvidence
		}
		for k, v := range counts {
			if _, ok := c.Tokens[k]; ok || v <= 0 {
				return evidence.ErrEvidence
			}
			c.Tokens[k] = v
		}
	}
	return nil
}

// WalkSurvey applies one incoming edge at a time. Returning false skips
// the subtree of a shared block. Leaves are never read by this traversal.
func WalkSurvey(ctx context.Context, a evidence.Reader, id, snapshot string, edge func(string) (bool, error)) error {
	enter := func(id string) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if len(id) != 64 {
			return false, evidence.ErrEvidence
		}
		return edge(SurveyBlockKey(id))
	}
	var directory func(string, int) error
	directory = func(id string, depth int) error {
		if depth >= 256 {
			return evidence.ErrEvidence
		}
		ok, err := enter(id)
		if err != nil || !ok {
			return err
		}
		var page []string
		if err := readSurvey(a, id, &page); err != nil {
			return err
		}
		if len(page) < 3 || len(page) > 127 || page[0] != ":" {
			return evidence.ErrEvidence
		}
		for _, tag := range page {
			if tag == "" || tag == ":" {
				continue
			}
			tag, _, err := sizedLink(tag)
			if err != nil {
				return err
			}
			if tag[0] == '+' {
				if err := directory(tag[1:], depth+directoryBits); err != nil {
					return err
				}
			} else if _, err := enter(tag); err != nil {
				return err
			}
		}
		return nil
	}
	ok, err := enter(id)
	if err != nil || !ok {
		return err
	}
	var root surveyRoot
	if err := readSurvey(a, id, &root); err != nil {
		return err
	}
	if root.Snapshot != snapshot {
		return evidence.ErrEvidence
	}
	for _, fid := range root.Families {
		ok, err := enter(fid)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		var f savedFamily
		if err := readSurvey(a, fid, &f); err != nil {
			return err
		}
		for _, c := range f.Columns {
			for _, page := range c.Pages {
				if _, err := enter(page); err != nil {
					return err
				}
			}
			if c.Directory != "" {
				if err := directory(c.Directory, 0); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func SurveyBlocks(ctx context.Context, a evidence.Reader, id, snapshot string) ([]string, error) {
	var keys []string
	err := WalkSurvey(ctx, a, id, snapshot, func(k string) (bool, error) { keys = append(keys, k); return true, nil })
	return keys, err
}

// SurveyBlockKey resolves an immutable survey address within its owning archive.
func SurveyBlockKey(id string) string { return surveyPrefix + id }
