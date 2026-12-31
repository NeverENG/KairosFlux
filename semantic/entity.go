// Package semantic infers structural entity families and testable references
// from immutable snapshots. A structural match does not assign a business name.
package semantic

import (
	"bytes"
	"cmp"
	"encoding/json"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/ChronoBrew/KairosFlux/belief"
)

// Model is the storage-format adapter. Decode must be deterministic, including
// family assignment, field paths and canonicalization. Bump Revision on change.
type Model struct {
	Revision string
	Decode   func(source, key string, payload []byte) (family string, fields map[string]Scalar, err error)
}

// Scalar separates structural type counts from comparable identity tokens.
// Empty Token means the field cannot establish a link.
type Scalar struct{ Kind, Token string }
type Family struct{ Source, Template string }
type Endpoint struct {
	Family Family
	Path   string
}
type Entity struct {
	Family Family
	Rows   int
	Fields []Field
}
type Field struct {
	Path                      string
	Kinds                     map[string]int
	Present, Usable, Distinct int
	Identifier                bool
}

func valid(s string) bool { return s != "" && utf8.ValidString(s) }
func compareFamily(a, b Family) int {
	return cmp.Or(cmp.Compare(a.Source, b.Source), cmp.Compare(a.Template, b.Template))
}
func compareEndpoint(a, b Endpoint) int {
	return cmp.Or(compareFamily(a.Family, b.Family), cmp.Compare(a.Path, b.Path))
}

func (m Model) decode(source, key string, data []byte) (Family, map[string]Scalar, error) {
	template, fields, err := m.Decode(source, key, data)
	if err != nil {
		return Family{}, nil, err
	}
	if !valid(template) {
		return Family{}, nil, belief.ErrInvalid
	}
	for path, value := range fields {
		if !valid(path) || !valid(value.Kind) || !utf8.ValidString(value.Token) {
			return Family{}, nil, belief.ErrInvalid
		}
	}
	return Family{source, template}, fields, nil
}

// KV handles opaque keys, common segmented keys and nested JSON values.
// Numbers preserve their lexical representation: 9007199254740993 is not
// rounded, and "001" is never silently made equivalent to 1.
func KV() Model { return Model{Revision: "kv-json/1", Decode: decodeKV} }

func decodeKV(_, key string, payload []byte) (string, map[string]Scalar, error) {
	fields := map[string]Scalar{}
	template := "*"
	parts := []string{key}
	if i := strings.IndexAny(key, ":/|#"); i > 0 {
		sep := key[i : i+1]
		parts = strings.Split(key, sep)
		template = parts[0] + strings.Repeat(sep+"*", len(parts)-1)
	}
	for i, p := range parts {
		fields["key/"+strconv.Itoa(i)] = Scalar{"segment", p}
	}
	if !utf8.Valid(payload) {
		fields["value"] = Scalar{Kind: "opaque"}
		return template, fields, nil
	}
	if !json.Valid(payload) {
		// Do not use malformed object/array text as an identifier.
		if strings.HasPrefix(strings.TrimSpace(string(payload)), "{") || strings.HasPrefix(strings.TrimSpace(string(payload)), "[") {
			fields["value"] = Scalar{Kind: "opaque"}
		} else {
			fields["value"] = Scalar{"text", string(payload)}
		}
		return template, fields, nil
	}
	// The validity check above lets flat objects bypass Decoder.Token's
	// per-field buffers. Decide before emitting fields so a fallback cannot
	// mistake a partially decoded object for duplicate keys.
	raw := bytes.TrimSpace(payload)
	if raw[0] == '{' && !bytes.ContainsAny(raw[1:], "\\{[") {
		if err := flatObject(raw[1:len(raw)-1], fields); err != nil {
			return "", nil, err
		}
		return template, fields, nil
	}
	d := json.NewDecoder(bytes.NewReader(payload))
	d.UseNumber()
	if err := walk(d, "value", fields, 0); err != nil {
		return "", nil, err
	}
	return template, fields, nil
}

var escape = strings.NewReplacer("~", "~0", "/", "~1")

// flatObject takes the interior of a validated JSON object with no escapes
// or nested containers. Quotes delimit complete strings even with embedded
// commas or colons. Copy tokens out of the caller's mutable input.
func flatObject(body []byte, fields map[string]Scalar) error {
	fields["value"] = Scalar{Kind: "object"}
	body = bytes.TrimSpace(body)
	for len(body) > 0 {
		name, rest, _ := bytes.Cut(body[1:], []byte{'"'})
		path := "value/" + escape.Replace(string(name))
		if _, found := fields[path]; found {
			return belief.ErrInvalid
		}
		_, rest, _ = bytes.Cut(rest, []byte{':'})
		value := bytes.TrimSpace(rest)
		if value[0] == '"' {
			token, tail, _ := bytes.Cut(value[1:], []byte{'"'})
			fields[path] = Scalar{"string", string(token)}
			_, body, _ = bytes.Cut(tail, []byte{','})
		} else {
			token, tail, _ := bytes.Cut(value, []byte{','})
			switch token[0] {
			case 't', 'f':
				fields[path] = Scalar{Kind: "boolean"}
			case 'n':
				fields[path] = Scalar{Kind: "null"}
			default:
				fields[path] = Scalar{"number", string(bytes.TrimSpace(token))}
			}
			body = tail
		}
		body = bytes.TrimSpace(body)
	}
	return nil
}

func walk(d *json.Decoder, path string, fields map[string]Scalar, depth int) error {
	return walkFields(d, path, fields, depth, false, nil)
}

func walkFields(d *json.Decoder, path string, fields map[string]Scalar, depth int, keepBool bool, lists *arraySelection) error {
	if depth > 64 {
		return belief.ErrInvalid
	}
	token, err := d.Token()
	if err != nil {
		return err
	}
	switch v := token.(type) {
	case json.Delim:
		if v == '[' {
			fields[path] = Scalar{Kind: "array"}
			list := lists.collect(path)
			for d.More() {
				var raw json.RawMessage
				if err := d.Decode(&raw); err != nil {
					return err
				}
				if list != nil {
					if err := list.add(raw, lists.all, depth+1); err != nil {
						return err
					}
				}
			}
			if list != nil {
				for _, col := range list.columns {
					col.unknown = len(col.items) != list.rows
				}
			}
		} else {
			fields[path] = Scalar{Kind: "object"}
			for d.More() {
				name, err := d.Token()
				if err != nil {
					return err
				}
				child := path + "/" + escape.Replace(name.(string))
				if _, found := fields[child]; found {
					return belief.ErrInvalid
				}
				if err := walkFields(d, child, fields, depth+1, keepBool, lists); err != nil {
					return err
				}
			}
		}
		_, err = d.Token()
		return err
	case string:
		fields[path] = Scalar{"string", v}
	case json.Number:
		fields[path] = Scalar{"number", string(v)}
	case bool:
		fields[path] = Scalar{Kind: "boolean"}
		if keepBool {
			fields[path] = Scalar{"boolean", strconv.FormatBool(v)}
		}
	case nil:
		fields[path] = Scalar{Kind: "null"}
	}
	return nil
}
