package semantic

import (
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/ChronoBrew/KairosFlux/belief"
)

// Observation adds a bounded excerpt to an observed case attribute.
// Items counts observed booleans or strings passing the optional filter. Partial indicates
// unresolved elements. For a filtered negative the sample can show a row
// excluded by the filter, even when Items is zero. Only the pinned list
// proves absence.
type Observation struct {
	belief.Attribute
	Path, ItemPath, WherePath string
	Sample                    string
	Items                     int
	Partial, Truncated        bool
	Condition                 *ConditionSample
}

// ConditionSample identifies the original zero-based array index of Sample.
// Both match flags refer to the full strings in that same element.
// Unknown fields are distinct from known empty strings.
type ConditionSample struct {
	Index                     int
	WhereSample               string
	WhereTruncated            bool
	ItemKnown, WhereKnown     bool
	ItemMatched, WhereMatched bool
}

type conditionTrace struct {
	rank        int
	index       int
	item, guard Scalar
}

// Prefer a full witness, then an item that matched the main pattern but
// failed its filter. Keep the earliest equally informative example.
func (t *conditionTrace) consider(f extractor, index int, item, guard Scalar) {
	const fullMatch = 5
	if t.rank == fullMatch {
		return
	}
	hit := item.Kind == "string" && f.re.MatchString(item.Token)
	passes := guard.Kind == "string" && f.where.MatchString(guard.Token)
	rank := 1
	switch {
	case hit && passes:
		rank = fullMatch
	case hit:
		rank = 4
	case passes:
		rank = 3
	case item.Kind == "string" && guard.Kind == "string":
		rank = 2
	}
	if rank > t.rank {
		*t = conditionTrace{rank, index, item, guard}
	}
}

// Trace replays only the pinned sources behind a case. Like Miner.Inspect,
// it omits unknown and unobserved fields. A changed schema is rejected.
// Samples may contain source text and should be treated as evidence.
func (schema ContextSchema) Trace(b *belief.Belief, key string) ([]Observation, error) {
	reader, err := schema.newTraceReader()
	if err != nil {
		return nil, err
	}
	return reader.read(b, key)
}

// One reader is confined to one sequential batch. The callbacks can retain
// source payloads and must never survive into the next case.
type traceReader struct {
	miner   belief.Miner
	samples map[[2]string]func() Observation
}

func (schema ContextSchema) newTraceReader() (traceReader, error) {
	samples := map[[2]string]func() Observation{}
	m, err := schema.miner(samples)
	return traceReader{m, samples}, err
}

func (r traceReader) read(b *belief.Belief, key string) ([]Observation, error) {
	defer clear(r.samples)
	observed, err := r.miner.Inspect(b, key)
	if err != nil {
		return nil, err
	}
	out := make([]Observation, 0, len(observed))
	for _, a := range observed {
		out = append(out, r.samples[[2]string{a.Source, a.Field}]())
	}
	return out, nil
}

func (f extractor) describe(a belief.Attribute, data []byte, scalar Scalar, array *arrayFields) Observation {
	o := Observation{Attribute: a, Path: f.path, ItemPath: f.itemPath, WherePath: f.wherePath}
	sample := scalar.Token
	switch {
	case f.anyItem && f.boolean:
		col := array.booleans[f.itemPath]
		o.Items, o.Partial = col.observed, col.observed != array.rows
		sample = a.Value
	case f.anyItem:
		list := array.column(f)
		o.Items, o.Partial = len(list.items), list.unknown
		if f.where != nil {
			if t := array.guarded[f.name].sample; t.rank > 0 {
				c := &ConditionSample{Index: t.index, ItemKnown: t.item.Kind == "string", WhereKnown: t.guard.Kind == "string"}
				if c.ItemKnown {
					sample = t.item.Token
					c.ItemMatched = f.re.MatchString(sample)
				}
				if c.WhereKnown {
					c.WhereMatched = f.where.MatchString(t.guard.Token)
					c.WhereSample, c.WhereTruncated = excerpt(t.guard.Token, f.where, -1)
				}
				o.Condition = c
			}
			break
		}
		for i, item := range list.items {
			if i == 0 {
				sample = item
			}
			if f.re.MatchString(item) {
				sample = item
				break
			}
		}
	case f.path == "":
		sample = string(data)
	}
	o.Sample, o.Truncated = excerpt(sample, f.re, f.capture)
	return o
}

func excerpt(sample string, re *regexp.Regexp, capture int) (string, bool) {
	// Keep some left context even for a match far into a long document.
	start := 0
	if re != nil {
		if ix := re.FindStringSubmatchIndex(sample); ix != nil {
			start = ix[0]
			if capture >= 0 {
				start = ix[2*capture]
			}
			for i := 0; i < 48 && start > 0; i++ {
				_, size := utf8.DecodeLastRuneInString(sample[:start])
				start -= size
			}
		}
	}
	end := start
	for i := 0; i < 160 && end < len(sample); i++ {
		_, size := utf8.DecodeRuneInString(sample[end:])
		end += size
	}
	return strings.Clone(sample[start:end]), start > 0 || end < len(sample)
}
