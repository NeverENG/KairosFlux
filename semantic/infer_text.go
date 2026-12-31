package semantic

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

// TextVocabulary scopes automatic feature selection to short UTF-8 records.
// MinDocuments counts distinct discovery rows, never occurrences within a row.
// MaxDistinct bounds working memory. Exceeding it fails instead of silently
// biasing the vocabulary toward the first rows in storage order.
type TextVocabulary struct {
	MinDocuments, Limit, MaxDistinct int
}

type TextTerm struct {
	Text      string
	Documents int
	Feature   Feature
}

var ErrVocabularyLimit = errors.New("semantic: distinct text feature budget exceeded")

var textRuns = regexp.MustCompile(`[A-Za-z0-9_]+|[\p{Han}]+`)

// InferTextFeatures never examines holdout payloads or the target source.
// Freeze the resulting fields in the study's ContextSchema across updates.
// Relearning the vocabulary creates a separate schema, not a correction.
func (v TextVocabulary) InferTextFeatures(ctx context.Context, s *evidence.Snapshot, domain string) ([]TextTerm, error) {
	return v.inferText(ctx, s, domain, false, nil, nil, nil, 1)
}

// InferJSONTextFeatures selects recurring terms from nested string fields
// without knowing their paths. Counts and contrast are local to each path:
// absent, null and non-string values cannot establish a negative observation.
// Scalar names encode [path, term], array names [path, itemPath, term].
// Each record contributes once per term and column. Partial arrays may
// establish presence but never establish absence.
// Under a shared limit, each path gets its best term before any gets a second.
func (v TextVocabulary) InferJSONTextFeatures(ctx context.Context, s *evidence.Snapshot, domain string) ([]TextTerm, error) {
	return v.inferText(ctx, s, domain, true, nil, nil, nil, 1)
}

// ExtendText returns a separate schema for a new study. Only changed
// discovery documents contribute to term counts and contrast. Existing
// definitions (including aliases) and occupied names cannot consume slots.
// A domain with JSON pointers is explored as nested text. Keep the original
// schema to advance its existing beliefs without changing their identity.
func (v TextVocabulary) ExtendText(ctx context.Context, before, after *evidence.Snapshot, domain string, schema ContextSchema) (ContextSchema, []TextTerm, error) {
	changed, err := schema.changedRows(ctx, before, after, domain, domain)
	if err != nil {
		return nil, nil, err
	}
	nested := false
	for _, f := range schema[domain] {
		nested = nested || f.Path != ""
	}
	terms, err := v.inferText(ctx, after, domain, nested, changed, schema[domain], nil, 1)
	if err != nil {
		return nil, nil, err
	}
	return schema.withTerms(domain, terms), terms, nil
}

func (v TextVocabulary) inferText(ctx context.Context, s *evidence.Snapshot, domain string, nested bool, changed map[string]bool, existing map[string]Feature, rankedKeys []string, minControls int) ([]TextTerm, error) {
	if v.MinDocuments < 2 || v.Limit < 1 || v.MaxDistinct < v.Limit {
		return nil, belief.ErrInvalid
	}
	if changed != nil && len(changed) == 0 {
		if _, ok := s.Sources()[domain]; !ok {
			return nil, belief.ErrInvalid
		}
		return nil, ctx.Err()
	}
	type column struct {
		path, item string
		any        bool
	}
	type frequency struct {
		last, count, completeHits int
		ranked                    int
	}
	var ranked bool
	type term struct {
		column
		word string
	}
	counts := map[term]frequency{}
	complete := map[column]int{}
	empty := map[string]int{}
	row := 0
	observe := func(col column, items []string, known bool) error {
		if _, seen := complete[col]; !seen && len(complete) >= v.MaxDistinct {
			return ErrVocabularyLimit
		}
		if known {
			complete[col]++
		} else if _, seen := complete[col]; !seen {
			complete[col] = 0
		}
		add := func(word string) error {
			key := term{col, word}
			f, seen := counts[key]
			if f.last == row {
				return nil
			}
			if !seen && len(counts) >= v.MaxDistinct {
				return ErrVocabularyLimit
			}
			f.last = row
			f.count++
			if ranked {
				f.ranked++
			}
			if known {
				f.completeHits++
			}
			counts[key] = f
			return nil
		}
		for _, item := range items {
			if err := scanTextTerms(ctx, []byte(item), add); err != nil {
				return err
			}
		}
		return nil
	}
	err := belief.Explore(ctx, s, domain, func(c *belief.Case) error {
		if changed != nil && !changed[c.Key()] {
			return nil
		}
		data, ok := c.Payload(domain)
		if !ok || !utf8.Valid(data) {
			return nil
		}
		row++
		if rankedKeys != nil {
			_, ranked = slices.BinarySearch(rankedKeys, c.Key())
		}
		if !nested {
			return observe(column{}, []string{string(data)}, true)
		}
		if !json.Valid(data) {
			return belief.ErrInvalid
		}
		d := json.NewDecoder(bytes.NewReader(data))
		d.UseNumber()
		fields := map[string]Scalar{}
		lists := arraySelection{all: true, paths: map[string]*arrayFields{}}
		if err := walkFields(d, "value", fields, 0, false, &lists); err != nil {
			return err
		}
		for name, scalar := range fields {
			if scalar.Kind != "string" || name == "value" {
				continue
			}
			if err := observe(column{path: strings.TrimPrefix(name, "value")}, []string{scalar.Token}, true); err != nil {
				return err
			}
		}
		for key, array := range lists.paths {
			path := strings.TrimPrefix(key, "value")
			if path == "" {
				continue
			}
			if array.rows == 0 {
				if _, ok := empty[path]; !ok && len(empty) >= v.MaxDistinct {
					return ErrVocabularyLimit
				}
				empty[path]++
			}
			for item, list := range array.columns {
				if err := observe(column{path, item, true}, list.items, !list.unknown); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	known := map[Feature]bool{}
	for _, f := range existing {
		known[f] = true
	}
	var out []TextTerm
	priority := map[string]int{}
	for key, f := range counts {
		word := key.word
		observed := complete[key.column]
		if key.any {
			observed += empty[key.path]
		}
		// Complete non-hits bound the size of the comparison cohort.
		// A partial array without the term cannot establish a negative.
		if f.count < v.MinDocuments || observed-f.completeHits < minControls {
			continue
		}
		pattern := regexp.QuoteMeta(word)
		if r, _ := utf8.DecodeRuneInString(word); !unicode.Is(unicode.Han, r) {
			pattern = `(?i)\b` + pattern + `\b`
		}
		name := word
		if nested {
			parts := []string{key.path}
			if key.any {
				parts = append(parts, key.item)
			}
			encoded, _ := json.Marshal(append(parts, word))
			name = string(encoded)
		}
		feature := Feature{Path: key.path, Pattern: pattern, Any: key.any, ItemPath: key.item}
		if _, occupied := existing[name]; occupied || known[feature] {
			continue
		}
		if f.ranked > 0 {
			priority[name] = f.ranked
		}
		out = append(out, TextTerm{Text: name, Documents: f.count, Feature: feature})
	}
	slices.SortFunc(out, func(a, b TextTerm) int {
		return cmp.Or(cmp.Compare(b.Documents, a.Documents), strings.Compare(a.Text, b.Text))
	})
	if nested && len(out) > v.Limit {
		// Preserve frequency order within each rank across paths.
		ranks := map[column]int{}
		var rounds [][]TextTerm
		for _, t := range out {
			col := column{t.Feature.Path, t.Feature.ItemPath, t.Feature.Any}
			i := ranks[col]
			if i == len(rounds) {
				rounds = append(rounds, nil)
			}
			rounds[i] = append(rounds[i], t)
			ranks[col]++
		}
		out = out[:0]
		for _, round := range rounds {
			out = append(out, round...)
			if len(priority) == 0 && len(out) >= v.Limit {
				break
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Reserve one slot for the term covering the most distinct ranked
	// cases. Keep the existing path and frequency order for ties and
	// all remaining slots.
	if len(out) > v.Limit && len(priority) > 0 {
		best := 0
		for i, term := range out {
			if priority[term.Text] > priority[out[best].Text] {
				best = i
			}
		}
		selected := make([]TextTerm, 0, v.Limit)
		selected = append(selected, out[best])
		for _, prefer := range []bool{true, false} {
			for i, term := range out {
				if len(selected) == v.Limit {
					break
				}
				if i != best && (priority[term.Text] > 0) == prefer {
					selected = append(selected, term)
				}
			}
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return selected, nil
	}
	if len(out) > v.Limit {
		out = slices.Clone(out[:v.Limit])
	}
	return out, nil
}

func scanTextTerms(ctx context.Context, data []byte, add func(string) error) error {
	for pos := 0; pos < len(data); {
		if err := ctx.Err(); err != nil {
			return err
		}
		ix := textRuns.FindIndex(data[pos:])
		if ix == nil {
			break
		}
		part := data[pos+ix[0] : pos+ix[1]]
		pos += ix[1]
		if part[0] < utf8.RuneSelf {
			if len(part) < 3 || len(part) > 48 || !unicode.IsLetter(rune(part[0])) {
				continue
			}
			if err := add(strings.ToLower(string(part))); err != nil {
				return err
			}
			continue
		}
		// Overlapping pairs retain Chinese terms without a domain dictionary.
		var prev rune
		for offset, ch := range string(part) {
			if offset%1024 == 0 && ctx.Err() != nil {
				return ctx.Err()
			}
			if prev != 0 {
				if err := add(string([]rune{prev, ch})); err != nil {
					return err
				}
			}
			prev = ch
		}
	}
	return nil
}
