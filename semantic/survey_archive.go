package semantic

import (
	"cmp"
	"context"
	"encoding/json"
	"maps"
	"reflect"
	"slices"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/immutable"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

const surveyPrefix = "kf:survey:v1:"

type surveyRoot struct {
	Snapshot, Revision, Domain string
	MinDistinct                int
	Families                   []string
	Scores                     []savedScore
}

type savedScore struct {
	Relation Relation
	Score    overlap
}

type savedFamily struct {
	Family  Family
	Rows    int
	Columns map[string]savedColumn
}

type savedColumn struct {
	Distinct      int `json:",omitempty"`
	Usable        int `json:",omitempty"`
	Kinds, Tokens map[string]int
	Directory     string   `json:",omitempty"`
	Pages         []string `json:",omitempty"`
}

// Save seals the statistics of the last successful Advance. Each family
// is independently content-addressed. The snapshot lives in its own archive.
func (s *Survey) Save(ctx context.Context, a evidence.Archive) (string, error) {
	if s == nil || s.previous == nil || s.groups == nil || a == nil {
		return "", belief.ErrInvalid
	}
	// Reusing clean paths is valid only within the same archive instance.
	if s.owner != nil && (reflect.TypeOf(a).Kind() != reflect.Pointer || s.owner != a) {
		for _, g := range s.groups {
			g.sealed = ""
			for _, c := range g.columns {
				if err := c.hydrate(ctx, c.tree, 0, [32]byte{}, nil, false); err != nil {
					return "", err
				}
				c.reader, c.tree, c.before = nil, nil, nil
			}
		}
	}
	s.owner = a
	root := surveyRoot{Snapshot: s.previous.ID(), Revision: s.model.Revision, Domain: s.domain, MinDistinct: s.minDistinct}
	for _, f := range slices.SortedFunc(maps.Keys(s.groups), compareFamily) {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		g := s.groups[f]
		// Save can target another archive. Verify the old block there before
		// reusing its address without serializing the histograms again.
		if g.sealed != "" {
			key := surveyPrefix + g.sealed
			v, ok, err := a.GetVersion(key, 1)
			if err != nil {
				return "", err
			}
			if ok {
				if v.LogicalKey != key || v.Seq != 1 || v.PayloadHash() != g.sealed || v.PersistedHash != "" && v.PersistedHash != g.sealed {
					return "", evidence.ErrEvidence
				}
				root.Families = append(root.Families, g.sealed)
				continue
			}
		}
		block := savedFamily{f, g.rows, make(map[string]savedColumn, len(g.columns))}
		for path, c := range g.columns {
			col, err := c.persist(ctx, a)
			if err != nil {
				return "", err
			}
			block.Columns[path] = col
		}
		id, err := putSurvey(a, block)
		if err != nil {
			return "", err
		}
		g.sealed = id
		root.Families = append(root.Families, id)
	}
	for rel, score := range s.index.scores {
		root.Scores = append(root.Scores, savedScore{rel, score})
	}
	slices.SortFunc(root.Scores, func(a, b savedScore) int {
		return cmp.Or(compareEndpoint(a.Relation.From, b.Relation.From), compareEndpoint(a.Relation.To, b.Relation.To))
	})
	if err := ctx.Err(); err != nil {
		return "", err
	}
	id, err := putSurvey(a, root)
	if err == nil {
		s.releasePages(a)
	}
	return id, err
}

func putSurvey(a evidence.Archive, value any) (string, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	id := temporal.HashPayload(raw)
	if err := immutable.Put(a, surveyPrefix+id, id, raw, "semantic-survey"); err != nil {
		return "", err
	}
	return id, nil
}

func readSurvey(a evidence.Reader, id string, value any) error {
	if len(id) != 64 {
		return evidence.ErrEvidence
	}
	data, err := immutable.ReadView(a, surveyPrefix+id, 1, id)
	if err != nil {
		return err
	}
	if json.Unmarshal(data, value) != nil {
		return evidence.ErrEvidence
	}
	return nil
}

// RestoreSurvey rebuilds only the derived posting lists. No model callbacks,
// pair joins or access to mutable source databases are needed.
func (m Model) RestoreSurvey(ctx context.Context, a evidence.Reader, id string, snap *evidence.Snapshot) (*Survey, Catalog, error) {
	if err := ctx.Err(); err != nil {
		return nil, Catalog{}, err
	}
	if a == nil || snap == nil || m.Decode == nil {
		return nil, Catalog{}, belief.ErrInvalid
	}
	var root surveyRoot
	if err := readSurvey(a, id, &root); err != nil {
		return nil, Catalog{}, err
	}
	sources := snap.Sources()
	if _, ok := sources[root.Domain]; !ok || root.Revision != m.Revision || root.Snapshot != snap.ID() || root.MinDistinct < 2 {
		return nil, Catalog{}, ErrCutMismatch
	}
	s := m.Survey(root.Domain, root.MinDistinct)
	s.previous = snap
	s.owner = a
	s.groups = map[Family]*familyStats{}
	s.index = newTokenIndex()
	for _, block := range root.Families {
		if err := ctx.Err(); err != nil {
			return nil, Catalog{}, err
		}
		var f savedFamily
		if err := readSurvey(a, block, &f); err != nil {
			return nil, Catalog{}, err
		}
		if _, ok := sources[f.Family.Source]; !ok || !valid(f.Family.Template) || f.Rows < 1 || s.groups[f.Family] != nil {
			return nil, Catalog{}, evidence.ErrEvidence
		}
		g := &familyStats{sealed: block, rows: f.Rows, columns: map[string]*column{}}
		for path, col := range f.Columns {
			c, err := col.open(ctx, a, path, f.Rows)
			if err != nil {
				return nil, Catalog{}, err
			}
			if c.reader != nil {
				s.lazy = true
			}
			g.columns[path] = c
		}
		s.groups[f.Family] = g
	}
	for _, entry := range root.Scores {
		r, v := entry.Relation, entry.Score
		from, to := s.groups[r.From.Family], s.groups[r.To.Family]
		if from == nil || to == nil || r.From.Family.Source != root.Domain || r.To.Family.Source == root.Domain || s.index.scores[r] != (overlap{}) {
			return nil, Catalog{}, evidence.ErrEvidence
		}
		left, right := from.columns[r.From.Path], to.columns[r.To.Path]
		if left == nil || right == nil || v == (overlap{}) || v.Distinct < 0 || v.Hits < v.Distinct || v.Collisions < 0 || v.Hits > left.field.Usable-v.Collisions || v.Distinct > right.distinct() {
			return nil, Catalog{}, evidence.ErrEvidence
		}
		s.index.scores[r] = v
	}
	if err := s.index.populate(ctx, s.groups, s.domain, true); err != nil {
		return nil, Catalog{}, err
	}
	out, err := summarize(ctx, snap, s.domain, s.minDistinct, s.groups, s.index.scores)
	if err != nil {
		return nil, Catalog{}, err
	}
	return s, out, nil
}

func total(counts map[string]int, limit int) int {
	n := 0
	for k, v := range counts {
		if !valid(k) || v < 1 || v > limit-n {
			return -1
		}
		n += v
	}
	return n
}
