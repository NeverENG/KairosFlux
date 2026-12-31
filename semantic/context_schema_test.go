package semantic

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestContextSchema(t *testing.T) {
	var schema ContextSchema
	if err := json.Unmarshal([]byte(`{"notes":{"ticket":{"pattern":"issue (?P<value>[0-9]+)"},"mention":{"pattern":"(?i)cache"}},"events":{"code":{"path":"/meta/a~1b"},"verified":{"path":"/ok"},"empty":{"path":"/empty"},"absent":{"path":"/absent","pattern":"cache"}}}`), &schema); err != nil {
		t.Fatal(err)
	}
	m, err := schema.Miner()
	if err != nil {
		t.Fatal(err)
	}
	schema["notes"]["ticket"] = Feature{Pattern: "different"}
	m2, err := schema.Miner()
	if err != nil || m.Revision == m2.Revision {
		t.Fatal(err)
	}
	for _, test := range []struct {
		source, payload string
		want            map[string]string
	}{
		{"notes", "issue 127 Cache invalidated", map[string]string{"ticket": "127", "mention": "true"}},
		{"notes", "other", map[string]string{"mention": "false"}},
		{"events", `{"meta":{"a/b":17},"ok":false,"empty":""}`, map[string]string{"code": "number:17", "verified": "boolean:false", "empty": "string:"}},
		{"events", `{"meta":{"a/b":"17"},"ok":null}`, map[string]string{"code": "string:17"}},
	} {
		got, err := m.Decode(test.source, []byte(test.payload))
		if err != nil || !reflect.DeepEqual(got, test.want) {
			t.Fatal(test, got, err)
		}
	}
	for _, input := range []string{`{"ok":false,"ok":true}`, `{"broken":`} {
		if _, err := m.Decode("events", []byte(input)); err == nil {
			t.Fatal(input)
		}
	}
	for _, bad := range []Feature{{Pattern: "["}, {Path: "/bad~2"}, {Path: "bad"}} {
		if _, err := (ContextSchema{"s": {"f": bad}}).Miner(); err == nil {
			t.Fatal(bad)
		}
	}
}

func TestArrayEvidence(t *testing.T) {
	f := Feature{Path: "/changes/files", Pattern: `\.go$`, Any: true}
	schema := ContextSchema{"diff": {"go": f, "docs": {Path: f.Path, Any: true, Pattern: "^docs/"}}}
	m, err := schema.Miner()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ files, goValue, docsValue string }{
		{`[]`, "false", "false"},
		{`["x.go","docs/a"]`, "true", "true"},
		{`["x.go\ndocs/a"]`, "false", "false"},
		{`["a",null,42,{}]`, "", ""},
		{`[null,"x.go"]`, "true", ""},
		{`"x.go"`, "", ""},
		{`null`, "", ""},
	} {
		got, err := m.Decode("diff", []byte(`{"changes":{"files":`+tc.files+`}}`))
		if err != nil || got["go"] != tc.goValue || got["docs"] != tc.docsValue {
			t.Fatal(tc, got, err)
		}
	}
	for _, bad := range []Feature{{Any: true, Pattern: "."}, {Any: true, Path: f.Path}, {Any: true, Path: f.Path, Pattern: "(?P<value>.)"}} {
		if _, err := (ContextSchema{"source": {"field": bad}}).Miner(); err == nil {
			t.Fatal(bad)
		}
	}
	f.Any = false
	schema["diff"]["go"] = f
	other, err := schema.Miner()
	if err != nil || other.Revision == m.Revision {
		t.Fatal("changed array semantics reused old revision", err)
	}
}

func TestSameItemContext(t *testing.T) {
	var schema ContextSchema
	if err := json.Unmarshal([]byte(`{"changes":{
		"new":{"path":"/files","any":true,"itemPath":"/file/name","pattern":"[.]go$","wherePath":"/op","wherePattern":"^A$"},
		"any":{"path":"/files","any":true,"itemPath":"/file/name","pattern":"[.]go$"}
	}}`), &schema); err != nil {
		t.Fatal(err)
	}
	m, err := schema.Miner()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ files, added, any string }{
		{`[{"op":"M","file":{"name":"x.go"}},{"op":"A","file":{"name":"y.md"}}]`, "false", "true"},
		{`[{"op":"M"},{"file":{"name":"y.md"}}]`, "false", ""},
		{`[{"op":null,"file":{"name":"x.go"}}]`, "", "true"},
		{`[{"op":"A","file":{"name":42}}]`, "", ""},
		{`[null,{"op":"A","file":{"name":"x.go"}}]`, "true", "true"},
		{`[]`, "false", "false"},
		{`null`, "", ""},
	} {
		got, err := m.Decode("changes", []byte(`{"files":`+tc.files+`}`))
		if err != nil || got["new"] != tc.added || got["any"] != tc.any {
			t.Fatal(tc, got, err)
		}
	}
	f := schema["changes"]["new"]
	f.WherePattern = "^M$"
	schema["changes"]["new"] = f
	other, err := schema.Miner()
	if err != nil || other.Revision == m.Revision {
		t.Fatal("filter changed without schema revision", err)
	}
	for _, bad := range []string{"", "["} {
		f.WherePattern = bad
		schema["changes"]["new"] = f
		if _, err := schema.Miner(); err == nil {
			t.Fatal("accepted invalid condition", bad)
		}
	}
}
