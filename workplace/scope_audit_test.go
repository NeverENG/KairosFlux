package workplace_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/branch"
	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

// Read saved review reports as data only. No code or commands in reports run.
func TestReviewScopeAudit(t *testing.T) {
	pattern := os.Getenv("KF_REVIEW_REPORT_GLOB")
	if pattern == "" {
		t.Skip("set KF_REVIEW_REPORT_GLOB to local review JSON files")
	}
	checkReviewScopeAudit(t, pattern)
}

func TestPreviewScopeAudit(t *testing.T) {
	dir := t.TempDir()
	for name, data := range map[string]string{
		"one.json": `{"ID":"alpha","Kind":"go","Checked":"常规和边界用例各通过"}`,
		"two.json": `{"ID":"beta","Kind":"workflow","Checked":"未见目标"}`,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	checkReviewScopeAudit(t, filepath.Join(dir, "*.json"))
}

// File names are transport details. A report keeps its holdout assignment
// across renames, and duplicated exports must not amplify support.
type auditReport struct{ ID, Kind, Checked string }

func loadAuditReports(files []string) (map[string]auditReport, error) {
	reports := make(map[string]auditReport)
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			return nil, err
		}
		var r auditReport
		if err := json.Unmarshal(data, &r); err != nil {
			return nil, err
		}
		if r.ID == "" || r.Kind == "" || r.Checked == "" {
			return nil, errors.New("report requires ID, Kind and Checked")
		}
		if previous, ok := reports[r.ID]; ok && previous != r {
			return nil, errors.New("conflicting reports for same ID")
		}
		reports[r.ID] = r
	}
	return reports, nil
}

func TestAuditReportIdentity(t *testing.T) {
	dir := t.TempDir()
	paths := []string{filepath.Join(dir, "one.json"), filepath.Join(dir, "renamed.json")}
	for _, path := range paths {
		if err := os.WriteFile(path, []byte(`{"ID":"same","Kind":"go","Checked":"yes"}`), 0600); err != nil {
			t.Fatal(err)
		}
	}
	got, err := loadAuditReports(paths)
	if err != nil || len(got) != 1 || got["same"].Checked != "yes" {
		t.Fatal(got, err)
	}
	for _, raw := range []string{`{"ID":"same","Kind":"go","Checked":"changed"}`, `{"Kind":"go","Checked":"yes"}`} {
		if err := os.WriteFile(paths[1], []byte(raw), 0600); err != nil {
			t.Fatal(err)
		}
		if got, err := loadAuditReports(paths); err == nil || got != nil {
			t.Fatal("ambiguous input", got)
		}
	}
}

func checkReviewScopeAudit(t *testing.T, pattern string) {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	files, err := filepath.Glob(pattern)
	must(err)
	if len(files) == 0 {
		t.Fatal("no reports")
	}
	ctx := t.Context()
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir()})
	must(err)
	defer db.Close()
	cut := evidence.Cut{Name: "reports", Position: "1", Complete: true}
	reports, err := loadAuditReports(files)
	must(err)
	for key, report := range reports {
		payload, err := json.Marshal(report)
		must(err)
		n, err := db.PutVersioned(key, payload, 1, "reports", 1)
		must(err)
		cut.Refs = append(cut.Refs, evidence.Pin(key, n, payload))
	}
	s, err := evidence.Capture(ctx, db, evidence.Scope{Name: "reports", Until: 2}, evidence.Source{Cut: cut, Reader: db})
	must(err)
	head, err := branch.Create(ctx, db, "all", "tester", dependency.Input{Snapshot: s})
	must(err)
	x := semantic.Experiment{
		Schema: semantic.ContextSchema{"reports": {"scope": {Path: "/Kind", Pattern: ".+"}, "claim": {Path: "/Checked", Pattern: "常规和边界用例各通过"}}},
		Rule:   belief.Implication{If: belief.Attribute{Source: "reports", Field: "scope", Value: "true"}, Then: belief.Attribute{Source: "reports", Field: "claim", Value: "true"}},
		Policy: belief.Policy{MinDiscovery: 1, MinValidation: 1},
	}
	plan, prior, err := x.Stage(ctx, db, head, "tester", "claim")
	must(err)
	head, err = plan.Apply(ctx)
	must(err)
	fork, err := head.Fork(ctx, "go-only")
	must(err)
	x.Schema["reports"]["scope"] = semantic.Feature{Path: "/Kind", Pattern: "^go$"}
	plan, _, err = x.Stage(ctx, db, fork, "tester", "claim")
	must(err)
	fork, err = plan.Apply(ctx)
	must(err)
	_, candidate, err := semantic.OpenExperiment(ctx, db, fork, "claim")
	must(err)
	audit, err := belief.AuditCounterexamples(ctx, prior, candidate)
	must(err)
	merge, review, err := semantic.PreviewExperimentMerge(ctx, db, head, fork, "reviewer", "claim", nil)
	must(err)
	if !review.ScopeChanged || review.OutcomeChanged || review.PolicyChanged || review.Counterexamples != audit || review.Before != prior.Verification() || review.After != candidate.Verification() || len(merge.Applied) != 1 {
		t.Fatal(review)
	}
	again, err := branch.Open(ctx, db, "all")
	must(err)
	if again.ID() != head.ID() {
		t.Fatal("preview published a change")
	}
	excluded := audit.Discovery.Outside + audit.Validation.Outside
	if audit.Discovery.Supports+audit.Validation.Supports != 0 || audit.IntroducedDiscovery+audit.IntroducedValidation != 0 || excluded+audit.Discovery.Contradicts+audit.Validation.Contradicts != prior.Verification().Discovery.Contradicts+prior.Verification().Validation.Contradicts {
		t.Fatal(audit)
	}
	clean := review
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if rows, err := clean.CounterexampleCases(canceled, 1); rows != nil || !errors.Is(err, context.Canceled) {
		t.Fatal("canceled", err)
	}
	if rows, err := clean.CounterexampleCases(ctx, 0); rows != nil || !errors.Is(err, belief.ErrInvalid) {
		t.Fatal("invalid limit", err)
	}
	alternate, err := head.Fork(ctx, "change-outcome")
	must(err)
	alt, _, err := semantic.OpenExperiment(ctx, db, alternate, "claim")
	must(err)
	alt.Rule.Then.Value = "false"
	alt.Policy.MinValidation++
	p, _, err := alt.Stage(ctx, db, alternate, "tester", "claim")
	must(err)
	alternate, err = p.Apply(ctx)
	must(err)
	if _, _, err := semantic.PreviewExperimentMerge(ctx, db, fork, alternate, "reviewer", "claim", nil); !errors.Is(err, branch.ErrConflict) {
		t.Fatal("unresolved write", err)
	}
	if _, _, err := semantic.PreviewExperimentMerge(ctx, db, fork, alternate, "reviewer", "claim", map[string]branch.Choice{"claim": branch.KeepTarget}); !errors.Is(err, belief.ErrInvalid) {
		t.Fatal("audited retained claim", err)
	}
	selected, review, err := semantic.PreviewExperimentMerge(ctx, db, fork, alternate, "reviewer", "claim", map[string]branch.Choice{"claim": branch.TakeSource})
	must(err)
	if !review.ScopeChanged || !review.OutcomeChanged || !review.PolicyChanged {
		t.Fatal(review)
	}
	published, err := selected.Apply(ctx)
	must(err)
	_, actual, err := semantic.OpenExperiment(ctx, db, published, "claim")
	must(err)
	if actual.ID() != review.Counterexamples.Candidate || candidate.ID() != review.Counterexamples.Prior {
		t.Fatal("audited wrong selection")
	}
	// Even after a branch moves, the original preview must retain both
	// interpretations. The exported summary is not a source of evidence.
	clean.Counterexamples = belief.CounterexampleAudit{}
	traces, err := clean.CounterexampleCases(ctx, len(reports))
	must(err)
	observed := 0
	for _, tr := range traces {
		if tr.Base != nil || tr.Target.Revision != prior.ID() || tr.Source.Revision != candidate.ID() || tr.Target.Witness.Key != tr.Source.Witness.Key || tr.Target.Witness.Verdict != belief.Contradicts {
			t.Fatal("wrong frozen interpretation")
		}
		if tr.Source.Witness.Verdict == belief.Outside {
			observed++
			if tr.Source.Then != nil || tr.Target.Then == nil || tr.Target.Then.Observed == nil || tr.Source.If.Observed == nil || tr.Source.If.Observed.Value != "false" {
				t.Fatal("lost scope exclusion")
			}
		}
	}
	if observed != excluded {
		t.Fatal(observed, excluded)
	}
	sampled, err := review.CounterexampleCases(ctx, 1)
	must(err)
	seen := map[belief.VerdictPair]bool{}
	for _, tr := range sampled {
		pair := belief.VerdictPair{Left: tr.Target.Witness.Verdict, Right: tr.Source.Witness.Verdict}
		if seen[pair] || pair.Left != belief.Contradicts && pair.Right != belief.Contradicts {
			t.Fatal(pair)
		}
		seen[pair] = true
	}
	if review.Counterexamples.IntroducedDiscovery+review.Counterexamples.IntroducedValidation > 0 && len(sampled) == 0 {
		t.Fatal("missed newly introduced counterexamples")
	}
	t.Logf("verified prior counterexample traces=%d excluded=%d selected transition groups=%d", len(traces), observed, len(sampled))
	// The report has a nonempty summary by construction. Change only
	// the holdout minimum to isolate the effect of lowering a threshold.
	strict, err := head.Fork(ctx, "strict")
	must(err)
	threshold, _, err := semantic.OpenExperiment(ctx, db, strict, "claim")
	must(err)
	threshold.Schema["reports"]["claim"] = semantic.Feature{Path: "/Checked", Pattern: "(?s).+"}
	threshold.Policy.MinValidation = 2
	p, _, err = threshold.Stage(ctx, db, strict, "tester", "claim")
	must(err)
	strict, err = p.Apply(ctx)
	must(err)
	relaxed, err := strict.Fork(ctx, "relaxed")
	must(err)
	threshold.Policy.MinValidation = 1
	p, _, err = threshold.Stage(ctx, db, relaxed, "tester", "claim")
	must(err)
	relaxed, err = p.Apply(ctx)
	must(err)
	_, control, err := semantic.PreviewExperimentMerge(ctx, db, strict, relaxed, "reviewer", "claim", nil)
	must(err)
	if control.ScopeChanged || control.OutcomeChanged || !control.PolicyChanged || control.BeforeUnderCandidatePolicy != control.After || control.AfterUnderPriorPolicy != control.Before {
		t.Fatal("threshold isolation failed", control)
	}
	// The incoming branch has advanced. Publication still selects the
	// reviewed commit. A concurrent advance on the target must invalidate
	// the other preview.
	competing, _, err := semantic.PreviewExperimentMerge(ctx, db, head, strict, "second-review", "claim", nil)
	must(err)
	if clean.TargetCommit != head.ID() || clean.SourceCommit != fork.ID() || clean.Key != "claim" {
		t.Fatal("unbound audit")
	}
	pinned, err := merge.Apply(ctx)
	must(err)
	if _, err := competing.Apply(ctx); !errors.Is(err, branch.ErrStale) {
		t.Fatal("stale merge", err)
	}
	current, err := branch.Open(ctx, db, head.Name())
	must(err)
	if current.ID() != pinned.ID() {
		t.Fatal("stale preview overwrote target")
	}
	parents := current.Parents()
	if len(parents) != 2 || parents[0] != clean.TargetCommit || parents[1] != clean.SourceCommit {
		t.Fatal("wrong merge parents", parents)
	}
	for i, id := range parents {
		archived, err := branch.Checkout(ctx, db, id)
		must(err)
		_, b, err := semantic.OpenExperiment(ctx, db, archived, clean.Key)
		must(err)
		if b.ID() != []string{prior.ID(), candidate.ID()}[i] {
			t.Fatal("historical audit mismatch")
		}
	}
	_, accepted, err := semantic.OpenExperiment(ctx, db, current, clean.Key)
	must(err)
	if accepted.ID() != candidate.ID() || accepted.ID() == actual.ID() {
		t.Fatal("merged an unreviewed source revision")
	}
	t.Log("pinned source preserved, stale target rejected, both historical interpretations verified")
	control.Before.Discovery.Contradicts = 1
	if rows, err := control.CounterexampleCases(ctx, 1); err != nil || len(rows) != 0 {
		t.Fatal("spurious counterexample", err)
	}
	if _, err := control.CounterexampleCases(canceled, 1); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	t.Logf("threshold-only validation=%d before=%s after=%s after with prior policy=%s", control.After.Validation.Supports, control.Before.State, control.After.State, control.AfterUnderPriorPolicy.State)
	t.Logf("reports=%d excluded=%d prior=%+v candidate=%+v", len(reports), excluded, prior.Verification(), candidate.Verification())
}
