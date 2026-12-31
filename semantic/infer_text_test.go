package semantic

import (
	"errors"
	"strconv"
	"testing"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

func textInferenceSnapshot(t *testing.T, train, validation []string) *evidence.Snapshot {
	t.Helper()
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	notes := evidence.Cut{Name: "notes", Position: "1", Complete: true}
	for i := 0; len(train)+len(validation) > 0; i++ {
		key := strconv.Itoa(i)
		rows := &train
		if belief.ValidationKey(key) {
			rows = &validation
		}
		if len(*rows) == 0 {
			continue
		}
		value := []byte((*rows)[0])
		*rows = (*rows)[1:]
		seq, err := db.PutVersioned(key, value, 1, "test", 1)
		if err != nil {
			t.Fatal(err)
		}
		notes.Refs = append(notes.Refs, evidence.Pin(key, seq, value))
	}
	ctx := t.Context()
	snap, err := evidence.Capture(ctx, db, evidence.Scope{Name: "test", Until: 2}, evidence.Source{Reader: db, Cut: notes})
	if err != nil {
		t.Fatal(err)
	}
	return snap
}

func TestInferTextFeatures(t *testing.T) {
	ctx := t.Context()
	train := []string{"common Cache CACHE 缓存 缓存 oneoff oneoff", "common cache 缓存", "common elsewhere"}
	validation := []string{"hidden oneoff", "hidden oneoff"}
	snap := textInferenceSnapshot(t, train, validation)
	v := TextVocabulary{MinDocuments: 2, Limit: 10, MaxDistinct: 10}
	got, err := v.InferTextFeatures(ctx, snap, "notes")
	if err != nil || len(got) != 2 || got[0].Text != "cache" || got[1].Text != "缓存" || got[0].Documents != 2 || got[1].Documents != 2 {
		t.Fatal(got, err)
	}
	m, err := (ContextSchema{"notes": {"latin": got[0].Feature, "han": got[1].Feature}}).Miner()
	if err != nil {
		t.Fatal(err)
	}
	attrs, err := m.Decode("notes", []byte("cached 缓存命中"))
	if err != nil || attrs["latin"] != "false" || attrs["han"] != "true" {
		t.Fatal(attrs, err)
	}
	v.Limit = 1
	got, err = v.InferTextFeatures(ctx, snap, "notes")
	if err != nil || len(got) != 1 || got[0].Text != "cache" {
		t.Fatal(got, err)
	}
	v.MaxDistinct = 1
	if got, err := v.InferTextFeatures(ctx, snap, "notes"); !errors.Is(err, ErrVocabularyLimit) || got != nil {
		t.Fatal(got, err)
	}
}

func TestInferJSONTextFeatures(t *testing.T) {
	ctx := t.Context()
	s := textInferenceSnapshot(t, []string{
		`{"a/b":{"~":"CACHE cache"},"body":"cache","constant":"always","one":"split"}`,
		`{"a/b":{"~":"cache"},"body":"other","constant":"always","two":"split"}`,
		`{"a/b":{"~":""},"body":"cache","constant":null,"one":"","two":""}`,
		`{"constant":42,"body":null}`,
		`{}`,
	}, []string{"invalid", `{"constant":"contrast"}`})
	v := TextVocabulary{MinDocuments: 2, Limit: 8, MaxDistinct: 20}
	got, err := v.InferJSONTextFeatures(ctx, s, "notes")
	if err != nil || len(got) != 2 || got[0].Text != `["/a~1b/~0","cache"]` || got[1].Text != `["/body","cache"]` || got[0].Documents != 2 || got[1].Documents != 2 {
		t.Fatal(got, err)
	}
	m, err := (ContextSchema{"notes": {"left": got[0].Feature, "right": got[1].Feature}}).Miner()
	if err != nil {
		t.Fatal(err)
	}
	values, err := m.Decode("notes", []byte(`{"a/b":{"~":"Cache"},"body":"other"}`))
	if err != nil || values["left"] != "true" || values["right"] != "false" {
		t.Fatal(values, err)
	}
	v.Limit = 1
	top, err := v.InferJSONTextFeatures(ctx, s, "notes")
	if err != nil || len(top) != 1 || top[0] != got[0] {
		t.Fatal(top, err)
	}
	v.MaxDistinct = 1
	if out, err := v.InferJSONTextFeatures(ctx, s, "notes"); out != nil || !errors.Is(err, ErrVocabularyLimit) {
		t.Fatal(out, err)
	}
}

func TestNestedTextBudgetSharesPaths(t *testing.T) {
	s := textInferenceSnapshot(t, []string{
		`{"body":"long repeated","title":"brief"}`,
		`{"body":"long repeated","title":"brief"}`,
		`{"body":"long repeated","title":"other"}`,
		`{"body":"elsewhere"}`,
	}, nil)
	v := TextVocabulary{MinDocuments: 2, Limit: 2, MaxDistinct: 10}
	got, err := v.InferJSONTextFeatures(t.Context(), s, "notes")
	if err != nil || len(got) != 2 || got[0].Text != `["/body","long"]` || got[1].Text != `["/title","brief"]` {
		t.Fatal(got, err)
	}
}

func TestExtendText(t *testing.T) {
	ctx := t.Context()
	// Neither an unchanged document nor a new holdout should reach decoding.
	old := []string{"invalid", `{"title":"earlier"}`, `{"title":"earlier"}`}
	before := textInferenceSnapshot(t, old, nil)
	after := textInferenceSnapshot(t, append(old,
		`{"title":"common reserved fresh fresh earlier"}`,
		`{"title":"common reserved fresh"}`,
		`{"title":"common reserved"}`,
		`{"title":"contrast"}`,
	), []string{"invalid"})
	v := TextVocabulary{MinDocuments: 2, Limit: 1, MaxDistinct: 12}
	reserved := `["/title","reserved"]`
	schema := ContextSchema{
		"notes":  {"alias": {Path: "/title", Pattern: `(?i)\bcommon\b`}, reserved: {Path: "/custom"}},
		"target": {"status": {Path: "/status"}},
	}
	base, err := schema.Miner()
	if err != nil {
		t.Fatal(err)
	}
	next, terms, err := v.ExtendText(ctx, before, after, "notes", schema)
	if err != nil || len(terms) != 1 || terms[0].Text != `["/title","fresh"]` || terms[0].Documents != 2 ||
		next["notes"][reserved] != schema["notes"][reserved] || len(next["notes"]) != 3 {
		t.Fatal(next, terms, err)
	}
	m, err := next.Miner()
	if err != nil || m.Revision == base.Revision {
		t.Fatal("missing new identity", err)
	}
	_, repeat, err := v.ExtendText(ctx, before, after, "notes", next)
	if err != nil || len(repeat) != 0 {
		t.Fatal("learned stale or duplicate terms", repeat, err)
	}
	delete(next["target"], "status")
	delete(next["notes"], "alias")
	frozen, err := schema.Miner()
	if err != nil || base.Revision != frozen.Revision {
		t.Fatal("modified original study", err)
	}
	for _, pair := range [][2]*evidence.Snapshot{{after, after}, {after, before}} {
		_, terms, err := v.ExtendText(ctx, pair[0], pair[1], "notes", schema)
		if err != nil || len(terms) != 0 {
			t.Fatal("unchanged or removed inputs contributed", terms, err)
		}
	}
}

func TestInferJSONTextArrayTerms(t *testing.T) {
	ctx := t.Context()
	s := textInferenceSnapshot(t, []string{
		`{"tags":["Cache cache","CACHE","solo","solo"],"comments":[{"m/a":{"~":"缓存"}},{"m/a":{"~":"缓存"}}],"partial":["repeat"]}`,
		`{"tags":[null,"cache"],"comments":[{},{"m/a":{"~":"缓存"}}],"partial":["repeat",null]}`,
		`{"tags":[],"comments":[{"m/a":{"~":"other"}}],"partial":[null,"different"]}`,
		`{"tags":"cache","comments":[],"partial":null}`,
	}, []string{"invalid", `{"tags":["solo"],"partial":[]}`})
	v := TextVocabulary{MinDocuments: 2, Limit: 8, MaxDistinct: 16}
	terms, err := v.InferJSONTextFeatures(ctx, s, "notes")
	if err != nil || len(terms) != 2 || terms[0].Text != `["/comments","/m~1a/~0","缓存"]` || terms[1].Text != `["/tags","","cache"]` {
		t.Fatal(terms, err)
	}
	for _, term := range terms {
		if !term.Feature.Any || term.Documents != 2 {
			t.Fatal(term)
		}
	}
	schema := ContextSchema{"notes": {"tag": terms[1].Feature, "comment": terms[0].Feature}}
	m, err := schema.Miner()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ input, tag, comment string }{
		{`{"tags":["cache",null],"comments":[{},{"m/a":{"~":"缓存"}}]}`, "true", "true"},
		{`{"tags":[null,"other"],"comments":[{},{"m/a":{"~":"other"}}]}`, "", ""},
		{`{"tags":["ca","che"],"comments":[{"m/a":{"~":"缓"}},{"m/a":{"~":"存"}}]}`, "false", "false"},
		{`{"tags":[],"comments":[]}`, "false", "false"},
		{`{"tags":"cache","comments":null}`, "", ""},
	} {
		got, err := m.Decode("notes", []byte(tc.input))
		if err != nil || got["tag"] != tc.tag || got["comment"] != tc.comment {
			t.Fatal(got, err)
		}
	}
}
