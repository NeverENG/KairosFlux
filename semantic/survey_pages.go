package semantic

import (
	"context"
	"crypto/sha256"
	"encoding/json"

	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/immutable"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

// Split by hash prefix, never by rank. A new token cannot shift the
// boundaries of unrelated leaves. Only leaf addresses need persistence.
const pageCapacity = 128

type rankedToken struct {
	digest [32]byte
	token  string
}

func sealColumn(ctx context.Context, a evidence.Archive, c *column) (savedColumn, error) {
	col := savedColumn{Kinds: c.field.Kinds}
	if len(c.counts) <= pageCapacity {
		col.Tokens = c.counts
		return col, nil
	}
	entries := make([]rankedToken, 0, len(c.counts))
	for k := range c.counts {
		entries = append(entries, rankedToken{sha256.Sum256([]byte(k)), k})
	}
	batch := make([]immutable.Record, 0, immutable.BatchSize)
	flush := func() error {
		err := immutable.PutAll(ctx, a, "semantic-survey", batch)
		batch = batch[:0]
		return err
	}
	var split func([]rankedToken, int) error
	split = func(part []rankedToken, bit int) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(part) > pageCapacity {
			if bit == 256 {
				return evidence.ErrEvidence
			}
			i := 0
			for j := range part {
				if part[j].digest[bit/8]&(128>>(bit%8)) == 0 {
					part[i], part[j] = part[j], part[i]
					i++
				}
			}
			if i > 0 {
				if err := split(part[:i], bit+1); err != nil {
					return err
				}
			}
			if i < len(part) {
				return split(part[i:], bit+1)
			}
			return nil
		}
		counts := make(map[string]int, len(part))
		for _, e := range part {
			counts[e.token] = c.counts[e.token]
		}
		raw, err := json.Marshal(counts)
		if err != nil {
			return err
		}
		id := temporal.HashPayload(raw)
		col.Pages = append(col.Pages, id)
		batch = append(batch, immutable.Record{Key: surveyPrefix + id, Hash: id, Data: raw})
		if len(batch) == cap(batch) {
			return flush()
		}
		return nil
	}
	if err := split(entries, 0); err != nil {
		return savedColumn{}, err
	}
	return col, flush()
}

func (c *savedColumn) expand(ctx context.Context, a evidence.Reader) error {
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

// SurveyBlocks lists the immutable closure without rebuilding posting lists.
// Leaf bytes are checked by the archive inventory during collection.
func SurveyBlocks(ctx context.Context, a evidence.Reader, id, snapshot string) ([]string, error) {
	var root surveyRoot
	if err := readSurvey(a, id, &root); err != nil {
		return nil, err
	}
	if root.Snapshot != snapshot {
		return nil, evidence.ErrEvidence
	}
	keys := []string{surveyPrefix + id}
	for _, fid := range root.Families {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var f savedFamily
		if err := readSurvey(a, fid, &f); err != nil {
			return nil, err
		}
		keys = append(keys, surveyPrefix+fid)
		for _, c := range f.Columns {
			for _, page := range c.Pages {
				keys = append(keys, surveyPrefix+page)
			}
		}
	}
	return keys, nil
}

// SurveyBlockKey resolves an immutable survey address within its owning archive.
func SurveyBlockKey(id string) string { return surveyPrefix + id }
