package semantic

import (
	"errors"
	"reflect"
	"strconv"
	"testing"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

func TestInferPathFeatures(t *testing.T) {
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	notes := evidence.Cut{Name: "notes", Position: "1", Complete: true}
	events := evidence.Cut{Name: "events", Position: "1", Complete: true}
	put := func(c *evidence.Cut, key, data string) {
		seq, err := db.PutVersioned(key, []byte(data), 1, c.Name, 1)
		if err != nil {
			t.Fatal(err)
		}
		c.Refs = append(c.Refs, evidence.Pin(key, seq, []byte(data)))
	}
	train := []string{
		`{"m/a":{"x~":["a+/one.go","a+/two.go","a+/dup.tmp","a+/dup.tmp"]},"partial":["a.go"]}`,
		`{"m/a":{"x~":["a+/three.go",null]},"partial":["b.go"]}`,
		`{"m/a":{"x~":[]},"partial":[null]}`,
		`{"m/a":{"x~":null}}`,
	}
	// A malformed holdout must never reach the inference decoder.
	held := []string{`not json`, `{"partial":[]}`}
	for i := 0; len(train)+len(held) > 0; i++ {
		k := strconv.Itoa(i)
		batch := &train
		if belief.ValidationKey(k) {
			batch = &held
		}
		if len(*batch) == 0 {
			continue
		}
		put(&notes, k, "note")
		put(&events, k, (*batch)[0])
		*batch = (*batch)[1:]
	}
	put(&events, "not-in-domain", "malformed")
	snap, err := evidence.Capture(ctx, db, evidence.Scope{Name: "test", Until: 2}, evidence.Source{Reader: db, Cut: notes}, evidence.Source{Reader: db, Cut: events})
	if err != nil {
		t.Fatal(err)
	}
	v := TextVocabulary{MinDocuments: 2, Limit: 8, MaxDistinct: 32}
	terms, err := v.InferPathFeatures(ctx, snap, "notes", "events")
	if err != nil || len(terms) != 2 {
		t.Fatal(terms, err)
	}
	features := map[string]Feature{}
	for _, term := range terms {
		if term.Documents != 2 || term.Feature.Path != "/m~1a/x~0" {
			t.Fatal(term)
		}
		features[term.Feature.Pattern] = term.Feature
	}
	m, err := (ContextSchema{"events": features}).Miner()
	if err != nil {
		t.Fatal(err)
	}
	got, err := m.Decode("events", []byte(`{"m/a":{"x~":["aaa/file.go"]}}`))
	if err != nil || got["^a\\+/"] != "false" || got["\\.go$"] != "true" {
		t.Fatal(got, err)
	}
	v.Limit = 1
	one, err := v.InferPathFeatures(ctx, snap, "notes", "events")
	if err != nil || !reflect.DeepEqual(one, terms[:1]) {
		t.Fatal(one, err)
	}
	v.MaxDistinct = 1
	if out, err := v.InferPathFeatures(ctx, snap, "notes", "events"); out != nil || !errors.Is(err, ErrVocabularyLimit) {
		t.Fatal(out, err)
	}
}

func TestInferObjectArrayFeatures(t *testing.T) {
	ctx := t.Context()
	s := textInferenceSnapshot(t, []string{
		`{"files":[{"m/a":{"~":"x.go"},"other":"z.md"},{"m/a":{"~":"y.go"}}],"empty":[{"a":"1.txt"}]}`,
		`{"files":[{"m/a":{"~":"z.go"},"other":"x.md"}],"empty":[{"a":"2.txt"}]}`,
		`{"files":[{"m/a":{"~":"z.txt"}}],"empty":[]}`,
		`{"files":[{"other":null},{}]}`,
	}, []string{`{"files":[{"other":"one.txt"}]}`, "invalid"})
	v := TextVocabulary{MinDocuments: 2, Limit: 10, MaxDistinct: 32}
	terms, err := v.InferPathFeatures(ctx, s, "notes", "notes")
	if err != nil || len(terms) != 2 || terms[0].Feature.ItemPath != "/a" || terms[1].Feature.ItemPath != "/m~1a/~0" || terms[1].Documents != 2 {
		t.Fatal(terms, err)
	}
	f := terms[1].Feature
	schema := ContextSchema{"notes": {"go": f, "plain": {Path: "/files", Pattern: "[.]md$", Any: true}}}
	m, err := schema.Miner()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ files, goValue, plain string }{
		{`[]`, "false", "false"},
		{`null`, "", ""},
		{`[{"m/a":{"~":"x.txt"}}]`, "false", ""},
		{`[{"m/a":{"~":"x.txt"}},{}]`, "", ""},
		{`[{"m/a":{"~":null}},{"m/a":{"~":"x.go"}}]`, "true", ""},
		{`["x.md",{"m/a":{"~":"y.go"}}]`, "true", "true"},
		{`[{"m/a":{"~":42}}]`, "", ""},
	} {
		got, err := m.Decode("notes", []byte(`{"files":`+tc.files+`}`))
		if err != nil || got["go"] != tc.goValue || got["plain"] != tc.plain {
			t.Fatal(tc, got, err)
		}
	}
	if _, err := m.Decode("notes", []byte(`{"files":[{"m/a":null,"m/a":{"~":"x.go"}}]}`)); err == nil {
		t.Fatal("accepted duplicate item key")
	}
	for _, bad := range []Feature{{Path: "/files", ItemPath: "/name"}, {Path: "/files", ItemPath: "/~x", Any: true, Pattern: "."}} {
		if _, err := (ContextSchema{"notes": {"bad": bad}}).Miner(); err == nil {
			t.Fatal(bad)
		}
	}
	f.ItemPath = "/other"
	schema["notes"]["go"] = f
	other, err := schema.Miner()
	if err != nil || other.Revision == m.Revision {
		t.Fatal("item path missing from schema identity", err)
	}
}

func TestInferPathConditions(t *testing.T) {
	ctx := t.Context()
	s := textInferenceSnapshot(t, []string{
		`{"items":[{"file":"a.go","kind":"c++","fixed":"yes"},{"file":"b.go","kind":"c++","fixed":"yes"}]}`,
		`{"items":[{"file":"c.go","kind":"c++","fixed":"yes"}]}`,
		`{"items":[{"file":"d.go","kind":"other","fixed":"yes"},{"file":"readme","kind":"c++","fixed":"yes"}]}`,
		`{"items":[{"file":"e.go"},{"kind":"other"}]}`,
		`{"items":[]}`,
	}, []string{"invalid", `{"items":[{"file":"x.go","kind":"other","fixed":"no"}]}`})
	v := TextVocabulary{MinDocuments: 2, Limit: 8, MaxDistinct: 32}
	got, err := v.InferPathConditions(ctx, s, "notes", "notes")
	want := Feature{Path: "/items", Any: true, ItemPath: "/file", Pattern: `\.go$`, WherePath: "/kind", WherePattern: `^c\+\+$`}
	if err != nil || len(got) != 1 || got[0].Feature != want || got[0].Documents != 2 {
		t.Fatal(got, err)
	}
	m, err := (ContextSchema{"notes": {"found": got[0].Feature}}).Miner()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ items, result string }{
		{`[{"file":"x.go","kind":"c++"}]`, "true"},
		{`[{"file":"x.go","kind":"other"},{"file":"x.md","kind":"c++"}]`, "false"},
		{`[{"file":"x.go"},{"kind":"c++"}]`, ""},
	} {
		values, err := m.Decode("notes", []byte(`{"items":`+tc.items+`}`))
		if err != nil || values["found"] != tc.result {
			t.Fatal(tc, values, err)
		}
	}
	v.Limit = 1
	v.MaxDistinct = 2
	if out, err := v.InferPathConditions(ctx, s, "notes", "notes"); out != nil || !errors.Is(err, ErrVocabularyLimit) {
		t.Fatal(out, err)
	}
}

func TestSparsePathConditions(t *testing.T) {
	train := []string{
		`{"rows":[{"file":"first.go"},{"file":"second.go","type":"add"}]}`,
		`{"rows":[{"type":"wrong"},{"file":"x.go","type":"add"},{"file":"y.go","type":"add"}]}`,
		`{"rows":[{"file":"ignored.go"},{"type":"wrong"}]}`,
		`{"rows":[{"file":"blank.go","type":null},{"file":"note","type":"wrong"}]}`,
		`{"rows":[]}`,
	}
	v := TextVocabulary{MinDocuments: 2, Limit: 8, MaxDistinct: 32}
	infer := func(rows []string) []TextTerm {
		t.Helper()
		s := textInferenceSnapshot(t, rows, []string{"invalid"})
		got, err := v.InferPathConditions(t.Context(), s, "notes", "notes")
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	if got := infer(train); len(got) != 0 {
		t.Fatal("missing fields became contrast", got)
	}
	// The missing tag belongs to a non-matching item. The matched item
	// provides a definite contrast, even though the array is incomplete.
	got := infer(append(train, `{"rows":[{"file":"note"},{"file":"z.go","type":"edit"}]}`))
	if len(got) != 1 || got[0].Documents != 2 || got[0].Feature.WherePattern != "^add$" {
		t.Fatal("lost aligned evidence or crossed item boundaries", got)
	}
}

func TestExtendPaths(t *testing.T) {
	ctx := t.Context()
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	notes := evidence.Cut{Name: "notes", Position: "1"}
	events := evidence.Cut{Name: "events", Position: "1"}
	put := func(c *evidence.Cut, key, value string) {
		seq, err := db.PutVersioned(key, []byte(value), 1, c.Name, 1)
		if err != nil {
			t.Fatal(err)
		}
		ref := evidence.Pin(key, seq, []byte(value))
		for i, old := range c.Refs {
			if old.Key == key {
				c.Refs[i] = ref
				return
			}
		}
		c.Refs = append(c.Refs, ref)
	}
	capture := func() *evidence.Snapshot {
		s, err := evidence.Capture(ctx, db, evidence.Scope{Name: "test", Until: 2}, evidence.Source{Reader: db, Cut: notes}, evidence.Source{Reader: db, Cut: events})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	var keys []string
	held := ""
	for i := 0; len(keys) < 5 || held == ""; i++ {
		k := strconv.Itoa(i)
		if belief.ValidationKey(k) {
			held = k
		} else {
			keys = append(keys, k)
		}
	}
	for _, k := range keys[1:5] {
		put(&notes, k, "note")
	}
	put(&events, keys[0], `{"items":[{"name":"src/old.go"}]}`)
	put(&events, keys[1], `{"items":[]}`)
	put(&events, keys[3], "invalid")
	put(&events, keys[4], "invalid")
	before := capture()
	put(&notes, keys[0], "newly aligned")
	put(&events, keys[1], `{"items":[{"name":"src/new.go"}]}`)
	put(&events, keys[2], `{"items":[]}`)
	put(&notes, keys[3], "unrelated edit")
	put(&events, keys[4], "invalid") // same payload, different version
	put(&notes, held, "holdout")
	put(&events, held, "invalid")
	after := capture()
	schema := ContextSchema{"notes": {"tag": {Pattern: "note"}}}
	v := TextVocabulary{MinDocuments: 2, Limit: 8, MaxDistinct: 16}
	first, terms, err := v.ExtendPaths(ctx, before, after, "notes", "events", schema)
	if err != nil || len(terms) != 2 || len(first["events"]) != 2 || schema["events"] != nil {
		t.Fatal(terms, err)
	}
	for _, term := range terms {
		if term.Documents != 2 || term.Feature.ItemPath != "/name" {
			t.Fatal(term)
		}
	}
	schema["events"] = map[string]Feature{"alias": terms[0].Feature, terms[1].Text: {Path: "/custom"}}
	next, added, err := v.ExtendPaths(ctx, before, after, "notes", "events", schema)
	if err != nil || len(added) != 0 || !reflect.DeepEqual(next, schema) {
		t.Fatal(next, added, err)
	}
	delete(next["events"], "alias")
	if len(schema["events"]) != 2 {
		t.Fatal("mutated original schema")
	}
}

func TestExtendPathConditions(t *testing.T) {
	ctx := t.Context()
	old := []string{"invalid", `{"files":[{"path":"stale.go","op":"old"}]}`}
	before := textInferenceSnapshot(t, old, nil)
	after := textInferenceSnapshot(t, append(old,
		`{"files":[{"path":"one.go","op":"edit"}]}`,
		`{"files":[{"path":"two.go","op":"edit"}]}`,
		`{"files":[{"path":"three.go","op":"edit"},{"path":"note","op":"new+"}]}`,
		`{"files":[{"path":"four.go","op":"new+"},{"path":"dup.go","op":"new+"}]}`,
		`{"files":[null,{"path":"five.go","op":"new+"}]}`,
		`{"files":[{"path":"six.go"},{"op":"old"}]}`,
	), []string{"invalid"})
	existing := Feature{Any: true, Path: "/files", ItemPath: "/path", Pattern: `[.]go$`, WherePath: "/op", WherePattern: "^edit$"}
	schema := ContextSchema{"notes": {"custom": existing}}
	v := TextVocabulary{MinDocuments: 2, Limit: 1, MaxDistinct: 32}
	out, terms, err := v.ExtendPathConditions(ctx, before, after, "notes", "notes", schema)
	want := existing
	want.WherePattern = `^new\+$`
	if err != nil || len(terms) != 1 || terms[0].Feature != want || terms[0].Documents != 2 || out["notes"]["custom"] != existing || len(schema["notes"]) != 1 {
		t.Fatal(out, terms, err)
	}
	again, extra, err := v.ExtendPathConditions(ctx, before, after, "notes", "notes", out)
	if err != nil || len(extra) != 0 || !reflect.DeepEqual(again, out) {
		t.Fatal(again, extra, err)
	}
	reserved := terms[0].Text
	schema["notes"][reserved] = Feature{Path: "/other"}
	kept, extra, err := v.ExtendPathConditions(ctx, before, after, "notes", "notes", schema)
	if err != nil || len(extra) != 0 || kept["notes"][reserved].Path != "/other" {
		t.Fatal(kept, extra, err)
	}
	if _, extra, err := v.ExtendPathConditions(ctx, after, after, "notes", "notes", schema); err != nil || len(extra) != 0 {
		t.Fatal(extra, err)
	}
}

func TestInferJSONFeatures(t *testing.T) {
	ctx := t.Context()
	s := textInferenceSnapshot(t, []string{
		`{"x/y":{"~a":true},"flag":true,"files":["first.log"]}`,
		`{"x/y":{"~a":true},"flag":true,"files":["second.log"]}`,
		`{"x/y":{"~a":false},"flag":"false","files":[]}`,
		`{"flag":null}`, `{}`,
	}, []string{`{"flag":false}`, "invalid"})
	v := TextVocabulary{MinDocuments: 2, Limit: 4, MaxDistinct: 4}
	terms, err := v.InferJSONFeatures(ctx, s, "notes", "notes")
	if err != nil || len(terms) != 2 || terms[0].Text != "/x~1y/~0a" || terms[0].Documents != 2 || !terms[0].Feature.Boolean || !terms[1].Feature.Any {
		t.Fatal(terms, err)
	}
	paths, err := v.InferPathFeatures(ctx, s, "notes", "notes")
	if err != nil || !reflect.DeepEqual(paths, terms[1:]) {
		t.Fatal(paths, err)
	}
	m, err := ContextSchema{}.withTerms("notes", terms).Miner()
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range []struct{ input, want string }{
		{`{"x/y":{"~a":false}}`, "false"},
		{`{"x/y":{"~a":"false"}}`, ""},
		{`{"x/y":{"~a":null}}`, ""},
		{`{}`, ""},
	} {
		got, err := m.Decode("notes", []byte(row.input))
		if err != nil || got[terms[0].Text] != row.want {
			t.Fatal(row, got, err)
		}
	}
	v.Limit = 1
	one, err := v.InferJSONFeatures(ctx, s, "notes", "notes")
	if err != nil || !reflect.DeepEqual(one, terms[:1]) {
		t.Fatal(one, err)
	}
	v.MaxDistinct = 2
	if out, err := v.InferJSONFeatures(ctx, s, "notes", "notes"); !errors.Is(err, ErrVocabularyLimit) || out != nil {
		t.Fatal(out, err)
	}
}

func TestInferArrayBooleans(t *testing.T) {
	ctx := t.Context()
	s := textInferenceSnapshot(t, []string{
		`{"flags":[true,true],"rows":[{"x/y":{"~":true},"rare":true},{"x/y":{"~":true}}]}`,
		`{"flags":[null,true],"rows":[null,{"x/y":{"~":true},"rare":true}]}`,
		`{"flags":[false,false],"rows":[{"x/y":{"~":false},"rare":false},{"x/y":{"~":false}}]}`,
		`{"flags":[],"rows":[]}`,
		`{"rows":[{"rare":"false"}]}`,
	}, []string{`{"rows":[{"rare":false}]}`, "malformed"})
	v := TextVocabulary{MinDocuments: 2, Limit: 8, MaxDistinct: 16}
	terms, err := v.InferJSONFeatures(ctx, s, "notes", "notes")
	if err != nil || len(terms) != 2 {
		t.Fatal(terms, err)
	}
	want := []Feature{{Path: "/flags", Boolean: true, Any: true}, {Path: "/rows", ItemPath: "/x~1y/~0", Boolean: true, Any: true}}
	for i, term := range terms {
		if term.Feature != want[i] || term.Documents != 2 {
			t.Fatal(term)
		}
	}
	schema := ContextSchema{"notes": {"flag": want[0], "row": want[1], "text": {Path: "/rows", ItemPath: "/x~1y/~0", Any: true, Pattern: "true"}}}
	trace := map[[2]string]func() Observation{}
	m, err := schema.miner(trace)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ raw, flag, row, text string }{
		{`{"flags":[false],"rows":[{"x/y":{"~":false}}]}`, "false", "false", ""},
		{`{"flags":[false,null],"rows":[{"x/y":{"~":false}},{}]}`, "", "", ""},
		{`{"flags":["true"],"rows":[{"x/y":{"~":"true"}}]}`, "", "", "true"},
		{`{"flags":[],"rows":[]}`, "", "", "false"},
		{`{"flags":null}`, "", "", ""},
		{`{"flags":[true,null],"rows":[{},{"x/y":{"~":true}}]}`, "true", "true", ""},
	} {
		clear(trace)
		got, err := m.Decode("notes", []byte(tc.raw))
		if err != nil || got["flag"] != tc.flag || got["row"] != tc.row || got["text"] != tc.text {
			t.Fatal(tc, got, err)
		}
		if tc.row != "" {
			o := trace[[2]string{"notes", "row"}]()
			if o.Items != 1 || o.Sample != tc.row || o.Partial != (tc.row == "true") {
				t.Fatal(o)
			}
		}
	}
	for _, bad := range []Feature{
		{Boolean: true, Any: true, Path: "/rows", Pattern: "false"},
		{Boolean: true, Any: true, Path: "/rows", ItemPath: "/x", WherePath: "/group", WherePattern: "y"},
	} {
		if _, err := (ContextSchema{"notes": {"bad": bad}}).Miner(); !errors.Is(err, belief.ErrInvalid) {
			t.Fatal(bad, err)
		}
	}
}

func TestFocusedGainPerSide(t *testing.T) {
	for _, tc := range []struct {
		hits [2]int
		want int
	}{
		{[2]int{7, 8}, 2}, // gains of two on both sides do not add up
		{[2]int{2, 9}, 3}, // losses on one side do not erase gains on the other
		{[2]int{4, 5}, 0}, // preserve diagnostic ordering
		{[2]int{5, 6}, 0},
	} {
		p := featurePriority{baseline: [2]int{5, 6}, hits: tc.hits}
		if got := p.bestGain(); got != tc.want {
			t.Fatal(tc, got)
		}
	}
}

func TestFocusedVocabularyCountsCases(t *testing.T) {
	ctx := t.Context()
	snapshot := textInferenceSnapshot(t, []string{
		`{"files":["a.go","b.go","c.go","x.rs",null],"common":false}`,
		`{"files":["d.rs"],"common":false}`,
		`{"files":["e.go"],"common":true}`,
		`{"files":["f.go"],"common":true}`,
		`{"files":[],"common":true}`,
	}, []string{"bad JSON"})
	v := TextVocabulary{MinDocuments: 2, Limit: 1, MaxDistinct: 10}
	calls := 0
	priority := func(key string) featurePriority {
		if belief.ValidationKey(key) {
			t.Fatal("visited holdout")
		}
		calls++
		if calls <= 2 {
			return featurePriority{observed: focusCohorts{trigger: [2]int{1}}, failures: 1, failed: [2]bool{true}}
		}
		return featurePriority{observed: focusCohorts{control: [2]int{1}}}
	}
	terms, err := v.inferPaths(ctx, snapshot, "notes", "notes", nil, nil, true, priority)
	if err != nil || len(terms) != 1 || terms[0].Feature.Pattern != `\.rs$` || terms[0].Documents != 2 || calls != 5 {
		t.Fatal(terms, calls, err)
	}
	none, err := v.inferPaths(ctx, snapshot, "notes", "notes", nil, nil, true, func(string) featurePriority {
		return featurePriority{observed: focusCohorts{trigger: [2]int{1}}, supporting: 1}
	})
	if err != nil || len(none) != 0 {
		t.Fatal(none, err)
	}
}

func TestRetainOpposition(t *testing.T) {
	const last uint64 = 1 << 63
	for _, tc := range []struct {
		name string
		rows [4][2]uint64
		want string
	}{
		{"disjoint", [4][2]uint64{{1, 0}, {1, 0}, {0, 2}, {0, last}}, ""},
		{"stale split", [4][2]uint64{{1, 0}, {0, 1}, {0, 1}, {1, 0}}, "ac"},
		{"both beyond limit", [4][2]uint64{{1, 0}, {1, 0}, {0, last}, {last, 0}}, "cd"},
		{"keep second", [4][2]uint64{{1, 0}, {2, 0}, {0, 2}, {0, 1}}, "bc"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var terms []TextTerm
			for _, name := range "abcd" {
				terms = append(terms, TextTerm{Feature: Feature{Path: string(name)}})
			}
			got, err := retainOpposition(t.Context(), terms, 2, 1, func(f Feature, _ int) (uint64, uint64) {
				v := tc.rows[f.Path[0]-'a']
				return v[0], v[1]
			})
			if terms[0].Feature.Path+terms[1].Feature.Path != "ab" {
				t.Fatal("changed original shortlist")
			}
			if tc.want == "" && got == nil && err == nil {
				return
			}
			if err != nil || len(got) != 2 || got[0].Feature.Path+got[1].Feature.Path != tc.want {
				t.Fatal(got, err)
			}
		})
	}
}

// Only a later block opposes a. A block-first search would choose b
// instead. Bits in matching positions in separate blocks cannot oppose.
func TestRetainOppositionAcrossBlocks(t *testing.T) {
	terms := []TextTerm{{Text: "a", Feature: Feature{Path: "a"}}, {Text: "b", Feature: Feature{Path: "b"}}, {Text: "c", Feature: Feature{Path: "c"}}}
	got, err := retainOpposition(t.Context(), terms, 2, 2, func(f Feature, w int) (uint64, uint64) {
		switch f.Path {
		case "a":
			if w == 1 {
				return 1, 0
			}
		case "b":
			if w == 0 {
				return 0, 1
			}
		case "c":
			if w == 0 {
				return 1, 0
			}
			return 0, 1
		}
		return 0, 0
	})
	if err != nil || len(got) != 2 || got[0].Text != "a" || got[1].Text != "c" {
		t.Fatal(got, err)
	}
}

// Recover input positions in textInferenceSnapshot independent of lexical key order.
func focusedDiscoveryRows(count int) map[string]int {
	rows := map[string]int{}
	for n := 0; len(rows) < count; n++ {
		key := strconv.Itoa(n)
		if !belief.ValidationKey(key) {
			rows[key] = len(rows) + 1
		}
	}
	return rows
}

func TestFocusedControlEvidence(t *testing.T) {
	ctx := t.Context()
	// Only .go has a known negative control. A partial list with
	// no observed .rs is not evidence of absence. A partial hit counts.
	s := textInferenceSnapshot(t, []string{
		`{"files":["a.go","a.rs"],"busy":true}`,
		`{"files":["b.go","b.rs"],"busy":true}`,
		`{"files":[],"busy":false}`,
		`{"files":["c.rs"],"busy":true}`,
		`{"files":["d.rs",null],"busy":true}`,
		`{"files":[null],"busy":null}`,
	}, []string{"bad JSON"})
	rows := focusedDiscoveryRows(6)
	calls := 0
	priority := func(key string) featurePriority {
		calls++
		switch rows[key] {
		case 1, 2:
			return featurePriority{observed: focusCohorts{trigger: [2]int{1}}, failures: 1, failed: [2]bool{true}, hits: [2]int{1}}
		case 3:
			return featurePriority{observed: focusCohorts{trigger: [2]int{1}}}
		}
		return featurePriority{observed: focusCohorts{control: [2]int{1}}}
	}
	v := TextVocabulary{MinDocuments: 2, Limit: 1, MaxDistinct: 20}
	terms, err := v.inferTargets(ctx, s, "notes", "notes", nil, nil, true, priority, nil, 1)
	if err != nil || len(terms) != 1 || terms[0].Feature.Pattern != `\.go$` || calls != 6 {
		t.Fatal(terms, calls, err)
	}
	calls = 0
	terms, err = v.inferTargets(ctx, s, "notes", "notes", nil, nil, true, priority, nil, 2)
	if err != nil || len(terms) != 0 {
		t.Fatal(terms, err)
	}
}

func TestFocusedControlSides(t *testing.T) {
	p := featurePriority{failed: [2]bool{true, true}, hits: [2]int{6, 3}, baseline: [2]int{2, 2}, observed: focusCohorts{trigger: [2]int{6, 7}, control: [2]int{2, 1}}, negative: focusCohorts{control: [2]int{0, 1}}}
	if !p.retainEligibleSides(2) || p.bestGain() != 1 {
		t.Fatal(p)
	}
	p.failed[1] = false
	if p.retainEligibleSides(2) {
		t.Fatal("pooled controls", p)
	}
	p.negative.control[0] = 1
	p.observed.trigger[0] = 1
	if p.retainEligibleSides(2) {
		t.Fatal("too few trigger hits", p)
	}
}

// Compare the rate calculation against integer cross products on small cohorts.
func TestFocusedContrastBound(t *testing.T) {
	for hit := 0; hit <= 6; hit++ {
		for miss := 0; miss <= 6; miss++ {
			for yes := 0; yes <= 6; yes++ {
				for no := 0; no <= 6; no++ {
					p := featurePriority{failed: [2]bool{true}, observed: focusCohorts{trigger: [2]int{hit}, control: [2]int{yes}}, negative: focusCohorts{trigger: [2]int{miss}, control: [2]int{no}}}
					got := p.retainEligibleSides(2)
					want := hit >= 2 && yes+no >= 2 && hit*no > yes*miss
					if got != want {
						t.Fatal(hit, miss, yes, no, got)
					}
				}
			}
		}
	}
}

func TestFocusedContrastUnknown(t *testing.T) {
	// The third row has no known trigger. Its negative outcome must not
	// turn the possible 2/2 against 2/3 into a tie before exact evaluation.
	s := textInferenceSnapshot(t, []string{
		`{"flag":true}`, `{"flag":true}`, `{"flag":false}`,
		`{"flag":true}`, `{"flag":true}`, `{"flag":false}`,
	}, []string{"bad JSON"})
	rows := focusedDiscoveryRows(6)
	v := TextVocabulary{MinDocuments: 2, Limit: 1, MaxDistinct: 5}
	for _, unknown := range []bool{false, true} {
		priority := func(key string) featurePriority {
			switch rows[key] {
			case 1, 2:
				return featurePriority{observed: focusCohorts{trigger: [2]int{1}}, failures: 1, failed: [2]bool{true}, hits: [2]int{1}}
			case 3:
				if unknown {
					return featurePriority{}
				}
				return featurePriority{observed: focusCohorts{trigger: [2]int{1}}}
			default:
				return featurePriority{observed: focusCohorts{control: [2]int{1}}}
			}
		}
		terms, err := v.inferTargets(t.Context(), s, "notes", "notes", nil, nil, true, priority, nil, 2)
		if err != nil || (len(terms) == 1) != unknown {
			t.Fatal(unknown, terms, err)
		}
	}
}

// Neither a positive outcome nor an absent outcome on an unknown trigger
// can erase an unrelated miss. A partial array hit is still positive.
func TestFocusedUnknownCannotDisplaceCandidate(t *testing.T) {
	s := textInferenceSnapshot(t, []string{
		`{"flag":true,"files":["a.go","a.rs"]}`,
		`{"flag":true,"files":["b.go","b.rs"]}`,
		`{"flag":false,"files":[]}`,
		`{"flag":true,"files":["c.go",null]}`,
		`{"flag":true,"files":["d.go"]}`,
		`{"flag":true,"files":["e.go"]}`,
		`{"flag":false,"files":[]}`,
	}, []string{"bad JSON"})
	rows := focusedDiscoveryRows(7)
	priority := func(key string) featurePriority {
		switch rows[key] {
		case 1, 2:
			return featurePriority{observed: focusCohorts{trigger: [2]int{1}}, failures: 1, failed: [2]bool{true}, hits: [2]int{1}}
		case 3:
			return featurePriority{observed: focusCohorts{trigger: [2]int{1}}}
		case 4:
			return featurePriority{}
		default:
			return featurePriority{observed: focusCohorts{control: [2]int{1}}}
		}
	}
	v := TextVocabulary{MinDocuments: 2, Limit: 1, MaxDistinct: 10}
	terms, err := v.inferTargets(t.Context(), s, "notes", "notes", nil, nil, true, priority, nil, 2)
	if err != nil || len(terms) != 1 || terms[0].Feature.Pattern != `\.rs$` {
		t.Fatal(terms, err)
	}
}

func TestFocusedContrastFollowsGain(t *testing.T) {
	// The two eligible sides have contrasts of 1/4 and 1 respectively.
	for _, tc := range []struct {
		hits [2]int
		want float64
	}{
		{[2]int{4, 3}, 0.25},
		{[2]int{4, 4}, 1},
		{[2]int{3, 4}, 1},
		{[2]int{2, 1}, 0},
	} {
		p := featurePriority{
			hits: tc.hits, baseline: [2]int{2, 2}, failed: [2]bool{true, true},
			observed: focusCohorts{trigger: [2]int{4, 4}, control: [2]int{3, 0}},
			negative: focusCohorts{control: [2]int{1, 4}},
		}
		if !p.retainEligibleSides(2) || p.gainContrast != tc.want {
			t.Fatal(tc, p)
		}
	}
}

func TestFocusedSupportFollowsGain(t *testing.T) {
	for _, tc := range []struct {
		hits          [2]int
		otherControls int
		want          int
	}{
		{[2]int{4, 3}, 0, 4}, // larger gain on the smaller cohort
		{[2]int{4, 4}, 1, 4}, // stronger contrast on the smaller cohort
		{[2]int{4, 4}, 0, 7}, // equally strong, more joint support
		{[2]int{2, 2}, 0, 0}, // preserve diagnostic order
	} {
		p := featurePriority{
			hits: tc.hits, baseline: [2]int{2, 2}, failed: [2]bool{true, true},
			observed: focusCohorts{trigger: [2]int{4, 7}, control: [2]int{0, tc.otherControls}},
			negative: focusCohorts{control: [2]int{4, 4}},
		}
		if !p.retainEligibleSides(2) || p.gainSupport() != tc.want {
			t.Fatal(tc, p)
		}
	}
}
