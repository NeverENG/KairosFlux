package main

import (
	"strings"
	"testing"
)

func TestDecisionEvidence(t *testing.T) {
	const path = workflows + "/ci.yml"
	c := change{Head: "proposal", Paths: []string{path}}
	in := input{Base: "base", Changes: []change{c}}
	files := map[string]object{
		"base:" + path:     {OID: "v5", Text: "- uses: actions/setup-go@v5"},
		"proposal:" + path: {OID: "v6", Text: "- uses: actions/setup-go@v6"},
	}
	read := func() decision {
		t.Helper()
		got, err := evaluate(t.Context(), in, files)
		if err != nil {
			t.Fatal(err)
		}
		return got[c.Head]
	}
	if d := read(); d.Quiet || !strings.Contains(d.Title, "v6") {
		t.Fatal(d)
	}
	files["base:"+path] = files["proposal:"+path]
	if !read().Quiet {
		t.Fatal("identical content")
	}
	delete(files, "base:"+path)
	if d := read(); d != (decision{}) {
		t.Fatal("absent data cannot prove removal", d)
	}
}

func TestMovedPathLosesSupport(t *testing.T) {
	c := change{Head: "pr", Paths: []string{"network/banNet/connection.go"}}
	var revised bool
	get := func(source, path string) object {
		if source == "pr" {
			return object{OID: "f362fe4c645f6a212f1fe09283e9d776601fe1cb"}
		}
		if path == transport && !revised {
			return object{OID: "05b6b52ec6d94fbc18a238ed5ca0608eba6156b5"}
		}
		return object{}
	}
	if !judge(c, get).Quiet {
		t.Fatal("missing reviewed replacement")
	}
	revised = true
	if judge(c, get).Quiet {
		t.Fatal("stale replacement")
	}
}
