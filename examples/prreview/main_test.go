package main

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestReviewProof(t *testing.T) {
	for _, tt := range []struct {
		name, state, second, fileChange string
		changed, bad, quiet             bool
	}{
		{"agree", "covered", "covered", "modified", false, false, true},
		{"disagree", "covered", "partial", "modified", false, false, false},
		{"foreign citation", "covered", "covered", "modified", false, true, false},
		{"changed source", "covered", "covered", "modified", true, false, false},
		{"retired", "retired", "retired", "modified", false, false, true},
		{"new file", "retired", "retired", "added", false, false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := proposal{change: change{Number: 8, Head: "head", Title: "change"}, Files: []patch{{Filename: "old/path", Status: tt.fileChange}}}
			q := investigation{plan: plan{Number: 8, Intent: "test"}, Evidence: []excerpt{{1, "src", 1, "first"}, {2, "src", 2, "second"}}, MissingPaths: []string{"old/path"}}
			v := verdict{Number: 8, State: tt.state, Title: "action", Reason: "reason", Counterexample: "limit", Citations: []int{1}}
			w := v
			w.State = tt.second
			w.Citations = []int{2}
			if tt.bad {
				w.Citations = []int{12}
			}
			files := map[string]string{"src": "first\nsecond"}
			if tt.changed {
				files["src"] = "first\nother"
			}
			var out bytes.Buffer
			if err := decide(t.Context(), &out, t.TempDir(), input{Base: "base"}, []proposal{p}, files, []investigation{q}, []investigation{q}, map[int]verdict{8: v}, map[int]verdict{8: w}); err != nil {
				t.Fatal(err)
			}
			var got map[string]decision
			if err := json.Unmarshal(out.Bytes(), &got); err != nil || len(got) != 1 || got["8"].Quiet != tt.quiet {
				t.Fatal(err, got)
			}
		})
	}
}

func TestMovedAndCounterEvidence(t *testing.T) {
	p := proposal{Files: []patch{{Filename: "old/foo"}}}
	q := plan{Challenge: []string{"legacy"}}
	got := search(p, q, map[string]string{"new/foo": "replacement", "other": "legacy"}, true)
	if len(got.Evidence) != 2 || len(got.MissingPaths) != 1 {
		t.Fatal(got)
	}
}
