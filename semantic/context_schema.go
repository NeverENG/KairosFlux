package semantic

import (
	"bytes"
	"encoding/json"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

// ContextSchema names observations, never pairs of fields or conclusions.
// Sources align on the logical case key. Empty Path selects raw UTF-8.
// A JSON pointer selects a nested scalar. A pattern on observed text yields
// true or false, or the first named "value" capture when present.
type ContextSchema map[string]map[string]Feature
type Feature struct {
	// Boolean exposes only native JSON booleans as predicates. Other types
	// are unknown. Unmarked scalar paths keep their typed categorical values.
	Boolean bool   `json:"boolean,omitempty"`
	Path    string `json:"path,omitempty"`
	Pattern string `json:"pattern,omitempty"`
	// Any applies Pattern independently to each string in an array.
	// A non-string prevents a negative conclusion unless another item matches.
	Any bool `json:"any,omitempty"`
	// With Boolean, Any requires one true or a nonempty array of known
	// false values. Empty and partially known negatives remain unknown.
	// ItemPath optionally selects a field inside each array element.
	ItemPath string `json:"itemPath,omitempty"`
	// WherePath and WherePattern require a second string match in the
	// same array element. Both predicates must hold for one element.
	WherePath    string `json:"wherePath,omitempty"`
	WherePattern string `json:"wherePattern,omitempty"`
}

type extractor struct {
	name, path, itemPath string
	re                   *regexp.Regexp
	capture              int
	anyItem, boolean     bool
	wherePath            string
	where                *regexp.Regexp
}

type arraySelection struct {
	booleans bool
	all      bool
	paths    map[string]*arrayFields
}

// Store only the aggregate, never a second copy of the array.
type booleanColumn struct {
	observed int
	anyTrue  bool
}

func (b booleanColumn) value(rows int) (string, bool) {
	if b.anyTrue {
		return "true", true
	}
	return "false", rows > 0 && b.observed == rows
}

type arrayFields struct {
	booleans map[string]booleanColumn
	columns  map[string]*textList
	guarded  map[string]*guardedList
	rows     int
	present  bool
}

func (s *arraySelection) collect(path string) *arrayFields {
	if s == nil {
		return nil
	}
	a := s.paths[path]
	if a == nil && s.all {
		a = &arrayFields{columns: map[string]*textList{}}
		if s.booleans {
			a.booleans = map[string]booleanColumn{}
		}
		s.paths[path] = a
	}
	if a != nil {
		a.present = true
	}
	return a
}

func (a *arrayFields) column(f extractor) *textList {
	if a == nil || !a.present {
		return nil
	}
	if f.where != nil {
		return &a.guarded[f.name].textList
	}
	return a.columns[f.itemPath]
}

func (a *arrayFields) add(raw []byte, all bool, depth int) error {
	a.rows++
	addBool := func(path string, value bool) {
		if a.booleans == nil {
			return
		}
		col, ok := a.booleans[path]
		if !ok && !all {
			return
		}
		col.observed++
		col.anyTrue = col.anyTrue || value
		a.booleans[path] = col
	}
	appendValue := func(path, value string) {
		list := a.columns[path]
		if list == nil {
			if !all {
				return
			}
			list = &textList{}
			a.columns[path] = list
		}
		// Discovery needs original indexes only after the first gap.
		if all && len(list.items) != a.rows-1 {
			if list.positions == nil {
				list.positions = make([]int, len(list.items))
				for i := range list.positions {
					list.positions[i] = i
				}
			}
			list.positions = append(list.positions, a.rows-1)
		}
		list.items = append(list.items, value)
	}
	var fields map[string]Scalar
	switch raw[0] {
	case 't', 'f':
		addBool("", raw[0] == 't')
	case '"':
		var value string
		if err := json.Unmarshal(raw, &value); err != nil {
			return err
		}
		appendValue("", value)
	case '{':
		if !all && len(a.booleans) == 0 && len(a.guarded) == 0 && len(a.columns) == 1 && a.columns[""] != nil {
			return nil
		}
		d := json.NewDecoder(bytes.NewReader(raw))
		d.UseNumber()
		fields = map[string]Scalar{}
		if err := walkFields(d, "", fields, depth, a.booleans != nil, nil); err != nil {
			return err
		}
		for path, v := range fields {
			if v.Kind == "boolean" {
				addBool(path, v.Token == "true")
			} else if v.Kind == "string" {
				appendValue(path, v.Token)
			}
		}
	}
	for _, g := range a.guarded {
		g.add(fields, a.rows-1)
	}
	return nil
}

// Keep the two predicates together before collecting values. Independent
// column scans would allow matches from different elements to be combined.
type guardedList struct {
	textList
	f      extractor
	sample *conditionTrace
}

func (g *guardedList) add(fields map[string]Scalar, index int) {
	guard := fields[g.f.wherePath]
	value := fields[g.f.itemPath]
	if g.sample != nil {
		g.sample.consider(g.f, index, value, guard)
	}
	if guard.Kind == "string" && !g.f.where.MatchString(guard.Token) {
		return
	}
	if guard.Kind != "string" || value.Kind != "string" {
		// A definite mismatch on either side rules out this element even
		// when its other field is missing.
		if value.Kind != "string" || g.f.re.MatchString(value.Token) {
			g.unknown = true
		}
		return
	}
	g.items = append(g.items, value.Token)
}

type textList struct {
	items     []string
	positions []int
	unknown   bool
}

func (list *textList) position(i int) int {
	if list.positions != nil {
		return list.positions[i]
	}
	return i
}

func (list *textList) at(position int) (string, bool) {
	i := position
	if list.positions != nil {
		var ok bool
		i, ok = slices.BinarySearch(list.positions, position)
		if !ok {
			return "", false
		}
	}
	if i >= len(list.items) {
		return "", false
	}
	return list.items[i], true
}

func (list *textList) match(re *regexp.Regexp) (string, bool) {
	for _, item := range list.items {
		if re.MatchString(item) {
			return "true", true
		}
	}
	return "false", !list.unknown
}

// Miner freezes the schema. Changing paths or patterns changes the program
// identity, so a prior judgment cannot silently acquire a new interpretation.
func (schema ContextSchema) Miner() (belief.Miner, error) {
	return schema.miner(nil)
}

func (schema ContextSchema) miner(trace map[[2]string]func() Observation) (belief.Miner, error) {
	invalid := func() (belief.Miner, error) { return belief.Miner{}, belief.ErrInvalid }
	if len(schema) == 0 {
		return invalid()
	}
	fields := map[string][]extractor{}
	structured := map[string]bool{}
	for source, defs := range schema {
		if !valid(source) || len(defs) == 0 {
			return invalid()
		}
		for name, def := range defs {
			if !valid(name) || !utf8.ValidString(def.Pattern) || def.ItemPath != "" && !def.Any {
				return invalid()
			}
			if def.Boolean && (def.Path == "" || def.Pattern != "" || def.WherePath != "" || def.WherePattern != "") {
				return invalid()
			}
			f := extractor{boolean: def.Boolean, name: name, path: def.Path, itemPath: def.ItemPath, capture: -1}
			for _, p := range []string{def.Path, def.ItemPath, def.WherePath} {
				if p == "" {
					continue
				}
				if !utf8.ValidString(p) || !strings.HasPrefix(p, "/") {
					return invalid()
				}
				for i := 0; i < len(p); i++ {
					if p[i] == '~' && (i+1 == len(p) || p[i+1] != '0' && p[i+1] != '1') {
						return invalid()
					}
				}
				structured[source] = true
			}
			if def.WherePath != "" || def.WherePattern != "" {
				if !def.Any || def.ItemPath == "" || def.WherePath == "" || def.WherePattern == "" {
					return invalid()
				}
				re, err := regexp.Compile(def.WherePattern)
				if err != nil {
					return belief.Miner{}, err
				}
				f.wherePath, f.where = def.WherePath, re
			}
			if def.Pattern != "" {
				re, err := regexp.Compile(def.Pattern)
				if err != nil {
					return belief.Miner{}, err
				}
				f.re = re
				f.capture = re.SubexpIndex("value")
			}
			if def.Any {
				if f.path == "" || (!f.boolean && f.re == nil) || f.capture >= 0 {
					return invalid()
				}
				f.anyItem = true
			}
			fields[source] = append(fields[source], f)
		}
	}
	raw, err := json.Marshal(schema)
	if err != nil {
		return belief.Miner{}, err
	}
	return belief.Miner{Revision: "context/v1/" + temporal.HashPayload(raw), Decode: func(source string, data []byte) (map[string]string, error) {
		if !utf8.Valid(data) {
			return nil, nil
		}
		var values map[string]Scalar
		var lists map[string]*arrayFields
		if structured[source] {
			if !json.Valid(data) {
				return nil, belief.ErrInvalid
			}
			d := json.NewDecoder(bytes.NewReader(data))
			d.UseNumber()
			values = map[string]Scalar{}
			for _, f := range fields[source] {
				if f.anyItem {
					if lists == nil {
						lists = map[string]*arrayFields{}
					}
					key := "value" + f.path
					if lists[key] == nil {
						lists[key] = &arrayFields{columns: map[string]*textList{}}
					}
					if f.boolean {
						if lists[key].booleans == nil {
							lists[key].booleans = map[string]booleanColumn{}
						}
						lists[key].booleans[f.itemPath] = booleanColumn{}
					} else if f.where != nil {
						if lists[key].guarded == nil {
							lists[key].guarded = map[string]*guardedList{}
						}
						g := &guardedList{f: f}
						if trace != nil {
							g.sample = &conditionTrace{}
						}
						lists[key].guarded[f.name] = g
					} else {
						lists[key].columns[f.itemPath] = &textList{}
					}
				}
			}
			if err := walkFields(d, "value", values, 0, true, &arraySelection{paths: lists}); err != nil {
				return nil, err
			}
		}
		out := make(map[string]string, len(fields[source]))
		for _, f := range fields[source] {
			if f.anyItem {
				array := lists["value"+f.path]
				if f.boolean {
					if result, known := array.booleans[f.itemPath].value(array.rows); known {
						out[f.name] = result
					}
				} else if list := array.column(f); list != nil {
					if result, known := list.match(f.re); known {
						out[f.name] = result
					}
				}
				continue
			}
			var value string
			if f.path == "" {
				value = string(data)
			} else {
				v := values["value"+f.path]
				if f.boolean {
					if v.Kind == "boolean" {
						out[f.name] = v.Token
					}
					continue
				}
				switch v.Kind {
				case "string":
					value = v.Token
				case "number", "boolean":
					if f.re == nil {
						out[f.name] = v.Kind + ":" + v.Token
					}
					continue
				default:
					continue
				}
			}
			switch {
			case f.re == nil:
				out[f.name] = "string:" + value
			case f.capture < 0:
				out[f.name] = strconv.FormatBool(f.re.MatchString(value))
			default:
				match := f.re.FindStringSubmatchIndex(value)
				if match != nil && match[2*f.capture] >= 0 {
					out[f.name] = value[match[2*f.capture]:match[2*f.capture+1]]
				}
			}
		}
		if trace != nil {
			for _, f := range fields[source] {
				if result, ok := out[f.name]; ok {
					attr := belief.Attribute{Source: source, Field: f.name, Value: result}
					trace[[2]string{source, f.name}] = func() Observation {
						return f.describe(attr, data, values["value"+f.path], lists["value"+f.path])
					}
				}
			}
		}
		return out, nil
	}}, nil
}
