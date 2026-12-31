package semantic

import (
	"context"
	"encoding/json"
	"regexp"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

// InferPathConditions refines discovered path patterns with recurring
// sibling tags. It requires a discovery case where the path pattern holds
// but the same-item conjunction does not. A known pair can support a condition
// even in a partial array. Only rows with all paths and every relevant
// sibling observed can establish contrast.
func (v TextVocabulary) InferPathConditions(ctx context.Context, s *evidence.Snapshot, domain, source string) ([]TextTerm, error) {
	terms, err := v.InferPathFeatures(ctx, s, domain, source)
	if err != nil {
		return nil, err
	}
	patterns := map[Feature]*regexp.Regexp{}
	for _, t := range terms {
		if t.Feature.ItemPath != "" {
			patterns[t.Feature] = regexp.MustCompile(t.Feature.Pattern)
		}
	}
	return v.inferConditions(ctx, s, domain, source, patterns, nil, nil)
}

// ExtendPathConditions looks for new sibling tags on object-array patterns
// already in schema. It can refine a path even when every changed record
// matches that path. Existing filters remain intact. Alternative filters
// become separate fields for independent verification on the full cut.
func (v TextVocabulary) ExtendPathConditions(ctx context.Context, before, after *evidence.Snapshot, domain, source string, schema ContextSchema) (ContextSchema, []TextTerm, error) {
	if v.MinDocuments < 2 || v.Limit < 1 || v.MaxDistinct < v.Limit || len(schema[source]) == 0 {
		return nil, nil, belief.ErrInvalid
	}
	changed, err := schema.changedRows(ctx, before, after, domain, source)
	if err != nil {
		return nil, nil, err
	}
	if _, ok := after.Sources()[source]; !ok {
		return nil, nil, belief.ErrInvalid
	}
	patterns := map[Feature]*regexp.Regexp{}
	for _, f := range schema[source] {
		if f.Boolean || !f.Any || f.ItemPath == "" {
			continue
		}
		f.WherePath, f.WherePattern = "", ""
		if _, ok := patterns[f]; ok {
			continue
		}
		if len(patterns) >= v.MaxDistinct {
			return nil, nil, ErrVocabularyLimit
		}
		re, err := regexp.Compile(f.Pattern)
		if err != nil {
			return nil, nil, err
		}
		patterns[f] = re
	}
	terms, err := v.inferConditions(ctx, after, domain, source, patterns, changed, schema[source])
	if err != nil {
		return nil, nil, err
	}
	return schema.withTerms(source, terms), terms, nil
}

func (v TextVocabulary) inferConditions(ctx context.Context, s *evidence.Snapshot, domain, source string, patterns map[Feature]*regexp.Regexp, changed map[string]bool, existing map[string]Feature) ([]TextTerm, error) {
	if len(patterns) == 0 || changed != nil && len(changed) == 0 {
		return nil, ctx.Err()
	}
	type frequency struct{ last, docs, complete int }
	counts := map[Feature]frequency{}
	// An empty WherePattern counts all documents matching the base
	// pattern with complete observations of this sibling on matching items.
	row := 0
	record := func(f Feature, complete bool) error {
		n, ok := counts[f]
		if n.last == row {
			return nil
		}
		if !ok && len(counts) >= v.MaxDistinct {
			return ErrVocabularyLimit
		}
		n.last = row
		n.docs++
		if complete {
			n.complete++
		}
		counts[f] = n
		return nil
	}
	err := exploreArrays(ctx, s, domain, source, changed, false, func(_ string, lists arraySelection, _ map[string]Scalar) error {
		row++
		for base, re := range patterns {
			a := lists.paths["value"+base.Path]
			items := a.column(extractor{itemPath: base.ItemPath})
			if items == nil {
				continue
			}
			var matches []int
			for i, item := range items.items {
				if err := ctx.Err(); err != nil {
					return err
				}
				if re.MatchString(item) {
					matches = append(matches, items.position(i))
				}
			}
			if len(matches) == 0 {
				continue
			}
			for sibling, col := range a.columns {
				if sibling == "" || sibling == base.ItemPath {
					continue
				}
				f := base
				f.WherePath = sibling
				complete := !items.unknown
				if complete && col.unknown {
					for _, pos := range matches {
						if _, ok := col.at(pos); !ok {
							complete = false
							break
						}
					}
				}
				if complete {
					if err := record(f, true); err != nil {
						return err
					}
				}
				for _, pos := range matches {
					if err := ctx.Err(); err != nil {
						return err
					}
					tag, ok := col.at(pos)
					if !ok || !shortTag.MatchString(tag) {
						continue
					}
					f.WherePattern = "^" + regexp.QuoteMeta(tag) + "$"
					if err := record(f, complete); err != nil {
						return err
					}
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
	for f, n := range counts {
		if f.WherePattern == "" || n.docs < v.MinDocuments {
			continue
		}
		base := f
		base.WherePattern = ""
		if counts[base].complete == n.complete {
			continue
		}
		name, _ := json.Marshal([5]string{f.Path, f.ItemPath, f.Pattern, f.WherePath, f.WherePattern})
		if _, occupied := existing[string(name)]; occupied || known[f] {
			continue
		}
		out = append(out, TextTerm{Text: string(name), Documents: n.docs, Feature: f})
	}
	return rankArrayTerms(ctx, out, v.Limit, nil)
}

var shortTag = regexp.MustCompile(`^[\p{L}\p{N}_+.-]{1,24}$`)
