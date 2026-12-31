package semantic

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

func TestContextTrace(t *testing.T) {
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	cut := evidence.Cut{Name: "events", Position: "1", Complete: true}
	put := func(title string, files []any, hold bool) string {
		n := len(cut.Refs)
		k := strconv.Itoa(n)
		for belief.ValidationKey(k) != hold {
			k += "x"
		}
		data, err := json.Marshal(map[string]any{"title": title, "files": files})
		if err != nil {
			t.Fatal(err)
		}
		seq, err := db.PutVersioned(k, data, 1, cut.Name, 1)
		if err != nil {
			t.Fatal(err)
		}
		cut.Refs = append(cut.Refs, evidence.Pin(k, seq, data))
		return k
	}
	yes := put(strings.Repeat("前", 200)+"匹配"+strings.Repeat("后", 200), []any{nil, "x.txt", "y.go"}, false)
	outside := put("other", []any{}, false)
	unknown := put("匹配", []any{"x.txt", nil}, true)
	no := put("匹配", []any{"old.md", "readme"}, true)
	snap, err := evidence.Capture(ctx, db, evidence.Scope{Name: "test", Until: 2}, evidence.Source{Reader: db, Cut: cut})
	if err != nil {
		t.Fatal(err)
	}
	schema := ContextSchema{"events": {"title": {Path: "/title", Pattern: "匹配"}, "code": {Path: "/files", Pattern: "[.]go$", Any: true}}}
	m, err := schema.Miner()
	if err != nil {
		t.Fatal(err)
	}
	rows, err := m.Track(ctx, db, snap, "events", belief.Policy{MinDiscovery: 1, MinValidation: 1}, 1, nil, func(r belief.Implication) bool { return r.If.Field == "title" && r.If.Value == "true" })
	if err != nil || len(rows) != 1 {
		t.Fatal(rows, err)
	}
	b := rows[0].Belief
	if _, err := db.PutVersioned(no, []byte("{}"), 2, cut.Name, 1); err != nil {
		t.Fatal(err)
	}
	trace := func(key string, n int) []Observation {
		t.Helper()
		got, err := schema.Trace(b, key)
		if err != nil || len(got) != n {
			t.Fatal(got, err)
		}
		return got
	}
	a := trace(yes, 2)
	if !a[0].Truncated || !utf8.ValidString(a[0].Sample) || utf8.RuneCountInString(a[0].Sample) != 160 || !strings.Contains(a[0].Sample, "匹配") || a[1].Sample != "y.go" || !a[1].Partial || a[1].Items != 2 {
		t.Fatal(a)
	}
	negative := trace(no, 2)[1]
	if negative.Sample != "old.md" || negative.Items != 2 || negative.Partial || negative.Value != "false" {
		t.Fatal(negative)
	}
	trace(unknown, 1)
	trace(outside, 1)
	schema["events"]["title"] = Feature{Path: "/title"}
	if _, err := schema.Trace(b, yes); err == nil {
		t.Fatal("accepted a different schema")
	}
}

func TestConditionTrace(t *testing.T) {
	schema := ContextSchema{"events": {"added": {Any: true, Path: "/files", ItemPath: "/name", Pattern: "[.]go$", WherePath: "/op", WherePattern: "新增$"}}}
	trace := func(files string) Observation {
		t.Helper()
		samples := map[[2]string]func() Observation{}
		m, err := schema.miner(samples)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := m.Decode("events", []byte(`{"files":`+files+`}`)); err != nil {
			t.Fatal(err)
		}
		get := samples[[2]string{"events", "added"}]
		if get == nil {
			t.Fatal("expected an observed value")
		}
		return get()
	}
	split := trace(`[{"op":"新增","name":"x.md"},{"op":"修改","name":"old.go"}]`)
	if c := split.Condition; split.Value != "false" || split.Items != 1 || split.Sample != "old.go" || c == nil || c.Index != 1 || !c.ItemMatched || c.WhereMatched || c.WhereSample != "修改" {
		t.Fatal(split, c)
	}
	excluded := trace(`[{"op":"修改","name":"x.md"}]`)
	if c := excluded.Condition; excluded.Items != 0 || excluded.Sample != "x.md" || c == nil || c.Index != 0 || c.ItemMatched || c.WhereMatched {
		t.Fatal(excluded, c)
	}
	empty := trace(`[]`)
	if empty.Value != "false" || empty.Condition != nil {
		t.Fatal(empty)
	}
	missing := trace(`[{"name":"x.md"}]`)
	if c := missing.Condition; c == nil || !c.ItemKnown || c.WhereKnown || missing.Value != "false" {
		t.Fatal(missing, c)
	}
	yes := trace(`[null,{"op":"修改","name":"old.go"},{"op":"` + strings.Repeat("状态", 100) + `新增","name":"new.go"},{"op":"新增","name":"later.go"}]`)
	if c := yes.Condition; yes.Value != "true" || !yes.Partial || yes.Sample != "new.go" || c == nil || c.Index != 2 || !c.ItemMatched || !c.WhereMatched || !c.WhereTruncated || !utf8.ValidString(c.WhereSample) || !strings.HasSuffix(c.WhereSample, "新增") {
		t.Fatal(yes, c)
	}
}
