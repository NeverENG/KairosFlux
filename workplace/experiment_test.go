package workplace_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"sync"
	"testing"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/branch"
	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

func checkExperimentForks(t *testing.T, ctx context.Context, a branch.Store, s *evidence.Snapshot, x semantic.Experiment) belief.Impact {
	t.Helper()
	const key = "question"
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	root, err := branch.Create(ctx, a, "baseline", "owner", dependency.Input{Snapshot: s})
	must(err)
	plan, original, err := x.Stage(ctx, a, root, "owner", key)
	must(err)
	root, err = plan.Apply(ctx)
	must(err)
	attr := x.Rule.Then
	def := x.Schema[attr.Source][attr.Field]
	fork := func(status string) (*branch.Branch, *belief.Belief) {
		h, err := root.Fork(ctx, status)
		must(err)
		alt, _, err := semantic.OpenExperiment(ctx, a, h, key)
		must(err)
		f := def
		f.WherePath = "/status"
		f.WherePattern = "^" + status + "$"
		alt.Schema[attr.Source][attr.Field] = f
		plan, b, err := alt.Stage(ctx, a, h, "explorer", key)
		must(err)
		h, err = plan.Apply(ctx)
		must(err)
		h, err = branch.Open(ctx, a, status)
		must(err)
		restored, got, err := semantic.OpenExperiment(ctx, a, h, key)
		must(err)
		if restored.Schema[attr.Source][attr.Field] != f || got.ID() != b.ID() {
			t.Fatal("lost branch interpretation")
		}
		return h, got
	}
	added, left := fork("A")
	modified, right := fork("M")
	diff, err := left.Compare(right)
	must(err)
	t.Logf("rule=%+v added=%+v modified=%+v changed=%d", x.Rule, left.Verification(), right.Verification(), len(diff.Changes))
	if len(diff.Changes) > 0 {
		t.Logf("first change %+v", diff.Changes[0])
	}
	main, err := branch.Open(ctx, a, "baseline")
	must(err)
	if main.ID() != root.ID() {
		t.Fatal("fork changed baseline")
	}
	conflict, err := added.Preview(ctx, modified, "reviewer")
	must(err)
	if len(conflict.Conflicts) != 1 {
		t.Fatal("expected divergent interpretations")
	}
	if _, err = conflict.ApplyReviewed(ctx); !errors.Is(err, branch.ErrConflict) {
		t.Fatal(err)
	}
	review, err := semantic.ReviewExperimentConflict(ctx, a, added, modified, key, 1)
	must(err)
	if review.Base == nil || review.Base.ID() != original.ID() || review.Target.ID() != left.ID() || review.Source.ID() != right.ID() {
		t.Fatal("wrong merge base or sides")
	}
	checkConflictGroups(t, review, len(s.Sources()[x.Rule.If.Source].Keys()), len(diff.Changes))
	checkBatchTrace(t, ctx, review, diff.Changes)
	if _, err := semantic.ReviewExperimentConflict(ctx, a, main, modified, key, 1); !errors.Is(err, belief.ErrInvalid) {
		t.Fatal("treated clean merge as conflict", err)
	}
	// Resolve on an independent fork so the alternatives remain available.
	sandbox, err := added.Fork(ctx, "review-choice")
	must(err)
	choice, err := sandbox.PreviewWith(ctx, modified, "reviewer", map[string]branch.Choice{key: branch.TakeSource})
	must(err)
	chosen, err := choice.Apply(ctx)
	must(err)
	_, resolved, err := semantic.OpenExperiment(ctx, a, chosen, key)
	must(err)
	if resolved.ID() != right.ID() || !slices.Equal(chosen.Parents(), []string{added.ID(), modified.ID()}) {
		t.Fatal("incorrect resolution")
	}
	merge, err := main.Preview(ctx, modified, "reviewer")
	must(err)
	main, err = merge.Apply(ctx)
	must(err)
	_, selected, err := semantic.OpenExperiment(ctx, a, main, key)
	must(err)
	old, err := branch.Checkout(ctx, a, root.ID())
	must(err)
	_, prior, err := semantic.OpenExperiment(ctx, a, old, key)
	must(err)
	if selected.ID() != right.ID() || prior.ID() != original.ID() {
		t.Fatal("lost original or selected judgment")
	}
	return diff
}

func TestExperimentForks(t *testing.T) {
	ctx := t.Context()
	opts := kf.Options{DataDir: t.TempDir()}
	db, err := kf.NewEmbedded(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if db != nil {
			db.Close()
		}
	}()
	cut := evidence.Cut{Name: "events", Position: "1", Complete: true}
	for k, v := range map[string]string{
		"e": `{"files":[{"path":"code","status":"A"}]}`,
		"f": `{"title":"other","files":[{"path":"code","status":"A"}]}`,
		"a": `{"title":"fix","files":[{"path":"code","status":"A"}]}`,
		"b": `{"title":"fix","files":[{"path":"code","status":"M"}]}`,
		"c": `{"title":"fix","files":[{"path":"code"}]}`,
		"d": `{"title":"fix","files":[{"path":"code","status":"M"},{"path":"code"}]}`,
	} {
		n, err := db.PutVersioned(k, []byte(v), 42, "events", 1)
		if err != nil {
			t.Fatal(err)
		}
		cut.Refs = append(cut.Refs, evidence.Pin(k, n, []byte(v)))
	}
	s, err := evidence.Capture(ctx, db, evidence.Scope{Name: "demo", Until: 100}, evidence.Source{Cut: cut, Reader: db})
	if err != nil {
		t.Fatal(err)
	}
	x := semantic.Experiment{Schema: semantic.ContextSchema{"events": {"fix": {Path: "/title", Pattern: "fix"}, "code": {Path: "/files", Any: true, ItemPath: "/path", Pattern: "code"}}}, Policy: belief.Policy{MinDiscovery: 1, MinValidation: 1}, Rule: belief.Implication{If: belief.Attribute{Source: "events", Field: "fix", Value: "true"}, Then: belief.Attribute{Source: "events", Field: "code", Value: "true"}}}
	diff := checkExperimentForks(t, ctx, db, s, x)
	leftHead, err := branch.Open(ctx, db, "A")
	if err != nil {
		t.Fatal(err)
	}
	rightHead, err := branch.Open(ctx, db, "M")
	if err != nil {
		t.Fatal(err)
	}
	frozen, err := semantic.ReviewExperimentConflict(ctx, db, leftHead, rightHead, "question", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := frozen.Explain("absent"); !errors.Is(err, belief.ErrInvalid) {
		t.Fatal("invented a case", err)
	}
	for _, key := range []string{"e", "f"} {
		detail, err := frozen.Explain(key)
		if err != nil || detail.Target.Then != nil || detail.Source.Then != nil || (detail.Target.If.Observed == nil) != (key == "e") {
			t.Fatal("exposed unobserved consequent", key, detail, err)
		}
	}
	keys := []string{"a", "c", "b", "e", "d", "f", "a"}
	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() {
			rows, err := frozen.ExplainCases(ctx, keys)
			if err != nil || len(rows) != len(keys) {
				t.Error("batch", err)
				return
			}
			for i, key := range keys {
				single, err := frozen.Explain(key)
				if err != nil || !reflect.DeepEqual(rows[i], single) {
					t.Error("trace mismatch", key, err)
				}
			}
			rows[0].Target.Then.Observed.Sample = "changed"
			if rows[len(rows)-1].Target.Then.Observed.Sample != "code" {
				t.Error("duplicate trace aliases first")
			}
		})
	}
	wg.Wait()
	if partial, err := frozen.ExplainCases(ctx, []string{"a", "absent"}); partial != nil || !errors.Is(err, belief.ErrInvalid) {
		t.Fatal("partial result", err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if partial, err := frozen.ExplainCases(canceled, keys); partial != nil || !errors.Is(err, context.Canceled) {
		t.Fatal("canceled result", err)
	}
	batch := branchRefreshPlan(t, ctx, db, "", 1)
	if len(batch) != 1 || batch[0].Key != "c" || len(batch[0].Needs) != 2 || batch[0].Pin == nil || batch[0].Needs[0].BeliefID == batch[0].Needs[1].BeliefID {
		t.Fatal(batch)
	}
	head, err := branch.Open(ctx, db, "baseline")
	if err != nil {
		t.Fatal(err)
	}
	_, current, err := semantic.OpenExperiment(ctx, db, head, "question")
	if err != nil {
		t.Fatal(err)
	}
	// A receipt from one interpretation must not validate under another.
	data, err := json.Marshal(x.Schema)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := current.StageWithContext(ctx, head, "tester", "wrong", data)
	if err != nil {
		t.Fatal(err)
	}
	wrong, err := plan.Apply(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := semantic.OpenExperiment(ctx, db, wrong, "wrong"); err == nil {
		t.Fatal("accepted swapped schema")
	}
	cut.Position = "2"
	v := []byte(`{"title":"fix","files":[{"path":"code","status":"M"}]}`)
	n, err := db.PutVersioned("c", v, 43, "events", 1)
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range cut.Refs {
		if r.Key == "c" {
			cut.Refs[i] = evidence.Pin("c", n, v)
		}
	}
	next, err := s.Advance(ctx, db, evidence.Source{Cut: cut, Reader: db})
	if err != nil {
		t.Fatal(err)
	}
	results := checkExperimentReplay(t, ctx, db, next)
	frozen.Target = frozen.Source
	trace, err := frozen.Explain("c")
	if err != nil || trace.Target.Then == nil || trace.Target.Then.Feature.WherePattern != "^A$" || trace.Target.Then.Observed != nil || trace.Target.Witness.Verdict != belief.Unknown || trace.Base == nil || trace.Base.Witness.Verdict != belief.Supports {
		t.Fatal("historical trace changed", err, trace)
	}
	remaining := branchRefreshPlan(t, ctx, db, "next-", 2)
	if len(remaining) != 2 || remaining[0].Key != "e" || len(remaining[0].Needs) != 2 || remaining[0].Needs[0].Field != "fix" || remaining[1].Key != "d" || len(remaining[1].Needs) != 1 || remaining[1].Needs[0].BeliefID != results[0].Belief.ID() {
		t.Fatal(remaining)
	}
	newHead, err := branch.Open(ctx, db, "next-M")
	if err != nil {
		t.Fatal(err)
	}
	if mixed, err := semantic.PlanExperimentRefresh(ctx, db, []*branch.Branch{head, newHead}, "question", 1); !errors.Is(err, belief.ErrInvalid) || mixed != nil {
		t.Fatal("mixed snapshots", mixed, err)
	}
	for i, want := range []belief.Verdict{belief.Contradicts, belief.Supports} {
		impact := results[i].Impact
		if impact.Reused != 5 || len(impact.Changes) != 1 || impact.Changes[0] != (belief.VerdictChange{Key: "c", Before: belief.Unknown, After: want}) {
			t.Fatal(impact)
		}
	}
	later, _, err := current.Advance(ctx, next)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := current.Compare(later); !errors.Is(err, belief.ErrInvalid) {
		t.Fatal("compared different evidence cuts", err)
	}
	if len(diff.Changes) != 3 || diff.Changes[0].Before != belief.Supports || diff.Changes[0].After != belief.Contradicts || diff.Changes[1].Before != belief.Contradicts || diff.Changes[1].After != belief.Supports || diff.Changes[2].Before != belief.Unknown || diff.Changes[2].After != belief.Supports {
		t.Fatal(diff)
	}
	replay, err := frozen.Recheck(ctx, next)
	if err != nil {
		t.Fatal(err)
	}
	id, err := replay.SaveCheckpoint(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = kf.NewEmbedded(opts)
	if err != nil {
		t.Fatal(err)
	}
	saved, err := semantic.OpenReplayCheckpoint(ctx, replayReader{Reader: db, t: t}, id, 1)
	if err != nil {
		t.Fatal(err)
	}
	recovered, err := saved.PlanRefresh(ctx, 2, false)
	if err != nil || !reflect.DeepEqual(remaining, recovered) {
		t.Fatal("lost pending work after disk restart", recovered, err)
	}
	detail, err := saved.Explain("c")
	if err != nil || detail.Target.Witness.Verdict != belief.Contradicts || detail.Source.Witness.Verdict != belief.Supports || detail.Base == nil {
		t.Fatal("lost conflict after disk restart", err)
	}
	t.Logf("disk restart restored %d pending requests and opposing verdicts", len(recovered))

}

func checkExperimentReplay(t *testing.T, ctx context.Context, a branch.Store, s *evidence.Snapshot) []belief.Finding {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	root, err := branch.Create(ctx, a, "next", "owner", dependency.Input{Snapshot: s})
	must(err)
	var results []belief.Finding
	var parents, reopened []*belief.Belief
	var replayHeads []*branch.Branch
	for _, name := range []string{"A", "M"} {
		src, err := branch.Open(ctx, a, name)
		must(err)
		x, old, err := semantic.OpenExperiment(ctx, a, src, "question")
		must(err)
		dst, err := root.Fork(ctx, "next-"+name)
		must(err)
		plan, r, err := semantic.ReplayExperiment(ctx, a, src, dst, "agent", "question")
		must(err)
		if r.Rule != x.Rule || r.Belief.ParentID() != old.ID() {
			t.Fatal("lost judgment lineage")
		}
		empty, err := branch.Open(ctx, a, dst.Name())
		must(err)
		if empty.ID() != root.ID() {
			t.Fatal("preview advanced head")
		}
		dst, err = plan.Apply(ctx)
		must(err)
		if _, _, err := semantic.ReplayExperiment(ctx, a, src, dst, "agent", "question"); !errors.Is(err, branch.ErrConflict) {
			t.Fatal("overwrote target", err)
		}
		restored, err := branch.Open(ctx, a, dst.Name())
		must(err)
		_, got, err := semantic.OpenExperiment(ctx, a, restored, "question")
		must(err)
		prior, ok, err := got.Previous(ctx)
		must(err)
		if !ok || prior.ID() != old.ID() || got.ID() != r.Belief.ID() {
			t.Fatal("reopened wrong ancestry")
		}
		m, err := x.Schema.Miner()
		must(err)
		full, err := m.TestRule(ctx, a, s, x.Rule, x.Policy)
		must(err)
		delta, err := got.Compare(full)
		must(err)
		if len(delta.Changes) != 0 || got.Verification() != full.Verification() || got.Receipt().Proof != full.Receipt().Proof {
			t.Fatal("replay differs from full verification")
		}
		t.Logf("replay %s %s -> %s checked=%d reused=%d counts=%+v", name, r.Impact.Before, r.Impact.After, len(r.Impact.Checked), r.Impact.Reused, got.Verification())
		parents = append(parents, prior)
		reopened = append(reopened, got)
		replayHeads = append(replayHeads, restored)
		results = append(results, r)
	}
	delta, err := results[0].Belief.Compare(results[1].Belief)
	must(err)
	t.Logf("branch differences after replay=%d", len(delta.Changes))
	review, err := semantic.ReviewExperimentConflict(ctx, a, replayHeads[0], replayHeads[1], "question", 1)
	must(err)
	if review.Base != nil {
		t.Fatal("invented a base judgment")
	}
	checkConflictGroups(t, review, len(s.Sources()[results[0].Rule.If.Source].Keys()), len(delta.Changes))
	checkBatchTrace(t, ctx, review, delta.Changes)
	changes, err := belief.CompareReplays(ctx, parents[0], parents[1], results[0].Belief, results[1].Belief)
	must(err)
	checkReplayLineage(t, ctx, a, s, reopened, changes)
	restoredChanges, err := belief.CompareReplays(ctx, parents[0], parents[1], reopened[0], reopened[1])
	must(err)
	if !slices.Equal(changes, restoredChanges) {
		t.Fatal("divergence changed on reopen")
	}
	var added, modified, other int
	for _, change := range changes {
		if !change.After.Opposed() {
			other++
			continue
		}
		if change.After.Left == belief.Supports {
			added++
		} else {
			modified++
		}
		for i, r := range results {
			w, ok := r.Belief.Explain(change.Key)
			if !ok || len(w.Pins) == 0 || w.Verdict != []belief.Verdict{change.After.Left, change.After.Right}[i] {
				t.Fatal("missing evidence", change.Key)
			}
		}
	}
	t.Logf("changed disagreements=%d favorAdded=%d favorModified=%d other=%d", len(changes), added, modified, other)
	if len(changes) > 0 {
		t.Logf("first changed disagreement %+v", changes[0])
	}
	return results
}

func branchRefreshPlan(t *testing.T, ctx context.Context, a branch.Store, prefix string, budget int) []belief.RefreshRequest {
	t.Helper()
	var heads []*branch.Branch
	for _, name := range []string{"A", "M"} {
		h, err := branch.Open(ctx, a, prefix+name)
		if err != nil {
			t.Fatal(err)
		}
		heads = append(heads, h)
	}
	batch, err := semantic.PlanExperimentRefresh(ctx, a, append(heads, heads[0]), "question", budget)
	if err != nil {
		t.Fatal(err)
	}
	return batch
}

func checkConflictGroups(t *testing.T, r semantic.ExperimentReview, population, differences int) {
	t.Helper()
	var total, diff, opposed, unknown, sharedLoss, validation int
	for _, g := range r.Groups {
		total += g.Count
		validation += g.Validation
		if g.Target != g.Source {
			diff += g.Count
		}
		if (belief.VerdictPair{Left: g.Target, Right: g.Source}).Opposed() {
			opposed += g.Count
		}
		if g.Target == belief.Unknown || g.Source == belief.Unknown {
			unknown += g.Count
		}
		if g.Base == belief.Supports && g.Target == belief.Contradicts && g.Source == belief.Contradicts {
			sharedLoss += g.Count
		}
		if len(g.Samples) != 1 || g.Count < 1 || g.Validation > g.Count {
			t.Fatal(g)
		}
		trace, err := r.Explain(g.Samples[0])
		if err != nil {
			t.Fatal(err)
		}
		if (belief.VerdictPair{Left: g.Target, Right: g.Source}).Opposed() {
			match := trace.Target
			if g.Source == belief.Supports {
				match = trace.Source
			}
			if match.Then == nil || match.Then.Observed == nil || match.Then.Observed.Condition == nil || !match.Then.Observed.Condition.ItemMatched || !match.Then.Observed.Condition.WhereMatched {
				t.Fatal("missing matching array element")
			}
			t.Logf("conflict trace key=%s target=%s source=%s item=%q condition=%q", g.Samples[0], g.Target, g.Source, match.Then.Observed.Sample, match.Then.Observed.Condition.WhereSample)
		}
		sides := []*semantic.InterpretationTrace{trace.Base, &trace.Target, &trace.Source}
		for i, b := range []*belief.Belief{r.Base, r.Target, r.Source} {
			want := []belief.Verdict{g.Base, g.Target, g.Source}[i]
			if b == nil {
				if want != "" || sides[i] != nil {
					t.Fatal(g)
				}
				continue
			}
			side := sides[i]
			if side == nil || side.Revision != b.ID() || side.Witness.Verdict != want || side.Witness.Key != g.Samples[0] {
				t.Fatal("wrong side", i, side)
			}
			switch want {
			case belief.Outside:
				if side.Then != nil || side.If.Observed == nil || side.If.Observed.Value == side.If.Expected.Value {
					t.Fatal("outside read consequent", side)
				}
			case belief.Unknown:
				if side.If.Observed != nil && (side.Then == nil || side.Then.Observed != nil) {
					t.Fatal("missing observation treated as known", side)
				}
			default:
				if side.Then == nil || side.Then.Observed == nil || (side.Then.Observed.Value == side.Then.Expected.Value) != (want == belief.Supports) {
					t.Fatal("invalid interpretation", side)
				}
				if i > 0 && side.Then.Feature.WherePattern != []string{"", "^A$", "^M$"}[i] {
					t.Fatal("mixed schemas", side)
				}
			}
			w, ok := b.Explain(g.Samples[0])
			if !ok || w.Verdict != want {
				t.Fatal(g, w)
			}
		}
	}
	v := r.Target.Verification().Validation
	if total != population || diff != differences || validation != v.Supports+v.Contradicts+v.Outside+v.Unknown {
		t.Fatal(total, diff, validation)
	}
	t.Logf("merge review base=%t cases=%d differences=%d opposed=%d unknown=%d sharedLoss=%d", r.Base != nil, total, diff, opposed, unknown, sharedLoss)
}

func checkBatchTrace(t *testing.T, ctx context.Context, r semantic.ExperimentReview, changes []belief.VerdictChange) {
	t.Helper()
	if len(changes) == 0 {
		return
	}
	keys := make([]string, len(changes))
	for i, c := range changes {
		keys[i] = c.Key
	}
	batch, err := r.ExplainCases(ctx, keys)
	if err != nil || len(batch) != len(keys) {
		t.Fatal("batch trace failed", err)
	}
	for i, row := range batch {
		single, err := r.Explain(keys[i])
		if err != nil || !reflect.DeepEqual(row, single) || row.Target.Witness.Verdict != changes[i].Before || row.Source.Witness.Verdict != changes[i].After {
			t.Fatal("batch differs from individual trace", keys[i], err)
		}
	}
	t.Logf("batch traces verified=%d", len(batch))
}
