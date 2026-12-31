package semantic

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

func TestFocusAttemptArchive(t *testing.T) {
	var d StudyDecision
	raw, err := json.Marshal(d)
	if err != nil || bytes.Contains(raw, []byte("FocusAttempts")) || !d.validFocusAttempts() {
		t.Fatal(string(raw), err)
	}
	d.NewMatches = 1
	d.FocusAttempts = [2]FocusAttempt{
		{ReferenceRevision: strings.Repeat("a", 64), NewFailures: 3, NewMatches: 1, Score: 0.1, Ceiling: 0.4, Evaluated: true},
		{ReferenceRevision: strings.Repeat("b", 64), NewFailures: 2, NewMatches: 1, Score: 0.2, Ceiling: 0.3, Evaluated: true, Selected: true},
	}
	if !d.validFocusAttempts() {
		t.Fatal(d)
	}
	for name, change := range map[string]func(*StudyDecision){
		"wrong winner":         func(x *StudyDecision) { x.FocusAttempts[0].Score = 0.25 },
		"skipped search":       func(x *StudyDecision) { x.FocusAttempts[1].Evaluated = false },
		"inconsistent support": func(x *StudyDecision) { x.FocusAttempts[1].PriorSupport.Supports++ },
		"exceeds bound":        func(x *StudyDecision) { x.FocusAttempts[1].Score = 0.5 },
		"missing reference":    func(x *StudyDecision) { x.FocusAttempts[0].ReferenceRevision = "" },
		"unearned score":       func(x *StudyDecision) { x.FocusAttempts[0].PriorSupport.Unknown = 1 },
		"two winners":          func(x *StudyDecision) { x.FocusAttempts[0].Selected = true },
	} {
		copy := d
		change(&copy)
		if copy.validFocusAttempts() {
			t.Error(name)
		}
	}

	for i := range d.FocusAttempts {
		a := &d.FocusAttempts[i]
		a.MinContrast = a.Score * 4
		a.Challenger = StudyPrediction{
			Hypothesis: strings.Repeat([]string{"c", "d"}[i], 64),
			Rule:       belief.Implication{If: belief.Attribute{Source: "notes", Field: "x", Value: "true"}, Then: belief.Attribute{Source: "facts", Field: "y", Value: "true"}},
			Condition:  Feature{Pattern: "signal"}, Outcome: Feature{Path: "/flag", Boolean: true},
			Policy: belief.Policy{MinDiscovery: 3, MinValidation: 1},
		}
	}
	if !d.validFocusAttempts() {
		t.Fatal(d)
	}
	for name, change := range map[string]func(*FocusAttempt){
		"missing proposal": func(a *FocusAttempt) { a.Challenger = StudyPrediction{}; a.MinContrast = 0 },
		"bad field":        func(a *FocusAttempt) { a.Challenger.Outcome.Path = "broken" },
		"wrong score":      func(a *FocusAttempt) { a.MinContrast /= 2 },
		"wrong policy":     func(a *FocusAttempt) { a.Challenger.Policy.MinDiscovery++ },
	} {
		altered := d
		change(&altered.FocusAttempts[0])
		if altered.validFocusAttempts() {
			t.Error(name)
		}
	}
}

func TestRecountContrast(t *testing.T) {
	candidate := belief.Association{
		With:          belief.Proposal{Rule: belief.Implication{Then: belief.Attribute{Field: "proposed"}}, Support: 4, Hypothesis: belief.Hypothesis{Revision: "frozen"}},
		WithoutMisses: 4,
	}
	ref := belief.Association{
		With:       belief.Proposal{Rule: belief.Implication{Then: belief.Attribute{Field: "original"}}, Support: 3},
		WithMisses: 1, WithoutMisses: 4,
	}
	attempt := FocusAttempt{ReferenceRevision: "previous", MinContrast: 0.75, Challenger: StudyPrediction{Rule: candidate.With.Rule, Hypothesis: candidate.With.Hypothesis.ID()}}
	counts := belief.Counts{Supports: 3, Contradicts: 1}
	for _, pairs := range [][]belief.Association{{candidate, ref}, {ref, candidate}} {
		result, err := recountContrast(attempt, counts, pairs)
		if err != nil || result.ReferenceRevision != attempt.ReferenceRevision || result.Reference.With.Rule != ref.With.Rule || result.Candidate.With.Rule != candidate.With.Rule {
			t.Fatal(result, err)
		}
	}
	for _, change := range []func(*FocusAttempt, *belief.Counts, []belief.Association){
		func(a *FocusAttempt, _ *belief.Counts, _ []belief.Association) { a.MinContrast = 1 },
		func(a *FocusAttempt, _ *belief.Counts, _ []belief.Association) { a.Challenger.Hypothesis = "wrong" },
		func(_ *FocusAttempt, c *belief.Counts, _ []belief.Association) { c.Supports++ },
		func(_ *FocusAttempt, _ *belief.Counts, p []belief.Association) { p[1].Without.Support = 4 },
	} {
		a, c, p := attempt, counts, []belief.Association{ref, candidate}
		change(&a, &c, p)
		if got, err := recountContrast(a, c, p); err != belief.ErrInvalid || got.ReferenceRevision != "" {
			t.Fatal(got, err)
		}
	}
	if _, err := recountContrast(attempt, counts, []belief.Association{ref}); err != belief.ErrInvalid {
		t.Fatal(err)
	}
}

func TestControlSampler(t *testing.T) {
	ctx := t.Context()
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	left, right := evidence.Cut{Name: "trigger", Position: "1", Complete: true}, evidence.Cut{Name: "outcome", Position: "1", Complete: true}
	put := func(c *evidence.Cut, key, data string) {
		seq, err := db.PutVersioned(key, []byte(data), 1, c.Name, 1)
		if err != nil {
			t.Fatal(err)
		}
		c.Refs = append(c.Refs, evidence.Pin(key, seq, []byte(data)))
	}
	inputs := []string{`{"x":"false"}`, `{"x":"false"}`, `{"x":"false"}`, `{"x":"false"}`, `{}`, `{"x":"true"}`}
	outcomes := []string{"", `{}`, `{"old":"false","new":"true"}`, `{"old":"false","new":"true"}`, `{"new":"false"}`, `{"new":"false"}`}
	held := false
	for n := 0; len(inputs) > 0 || !held; n++ {
		key := strconv.Itoa(n)
		if belief.ValidationKey(key) {
			if !held {
				put(&left, key, "malformed")
				held = true
			}
			continue
		}
		if len(inputs) == 0 {
			continue
		}
		put(&left, key, inputs[0])
		if outcomes[0] != "" {
			put(&right, key, outcomes[0])
		}
		inputs, outcomes = inputs[1:], outcomes[1:]
	}
	cut, err := evidence.Capture(ctx, db, evidence.Scope{Name: "test", Until: 2}, evidence.Source{Reader: db, Cut: left}, evidence.Source{Reader: db, Cut: right})
	if err != nil {
		t.Fatal(err)
	}
	view := studyCandidateView{cut: cut, referenceField: "old"}
	view.attempt.Challenger.Rule = belief.Implication{If: belief.Attribute{Source: left.Name, Field: "x"}, Then: belief.Attribute{Source: right.Name, Field: "new"}}
	m := belief.Miner{Revision: "test", Decode: func(_ string, b []byte) (map[string]string, error) {
		var fields map[string]string
		err := json.Unmarshal(b, &fields)
		return fields, err
	}}
	var result FocusControls
	_, err = m.ObserveAlignedContrasts(ctx, cut, left.Name, right.Name, 1, 2, view.controlSampler(1, &result))
	if err != nil || len(result.Groups) != 3 {
		t.Fatal(result, err)
	}
	for _, g := range result.Groups {
		if len(g.Samples) != 1 {
			t.Fatal(g)
		}
		sample := g.Samples[0]
		if _, err := cut.Resolve(sample.Trigger); err != nil {
			t.Fatal(err)
		}
		if g.MissingRecord {
			if sample.Outcome != (evidence.Ref{}) || g.Count != 1 || g.Reference != ControlUnknown || g.Candidate != ControlUnknown {
				t.Fatal(g)
			}
			continue
		}
		if _, err := cut.Resolve(sample.Outcome); err != nil {
			t.Fatal(err)
		}
		if g.Count == 2 && g.Reference == ControlMiss && g.Candidate == ControlHit {
			continue
		}
		if g.Count != 1 || g.Reference != ControlUnknown || g.Candidate != ControlUnknown {
			t.Fatal(g)
		}
	}
	if _, err := StudyCandidateControls(ctx, nil, "", 0, 0); err != belief.ErrInvalid {
		t.Fatal(err)
	}
}
