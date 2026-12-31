package workplace_test

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/branch"
	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

func checkReplayLineage(t *testing.T, ctx context.Context, a branch.Store, s *evidence.Snapshot, reopened []*belief.Belief, want []belief.DivergenceChange) {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	l, err := branch.Open(ctx, a, "A")
	must(err)
	r, err := branch.Open(ctx, a, "M")
	must(err)
	review, err := semantic.ReviewExperimentConflict(ctx, a, l, r, "question", 0)
	must(err)
	*review.Source = *review.Target
	before, err := review.PlanRefresh(ctx, 100, false)
	must(err)
	// Simulate an interrupted ingestion without changing any real source.
	var sources []evidence.Source
	for _, cut := range s.Cuts() {
		sources = append(sources, evidence.Source{Cut: evidence.Cut{Name: cut.Name, Position: "interrupted"}})
	}
	partial, err := s.Advance(ctx, a, sources...)
	must(err)
	cursor := *partial
	interrupted, err := review.Recheck(ctx, &cursor)
	must(err)
	cursor = *s
	restored, err := interrupted.Recheck(ctx, &cursor)
	must(err)
	fork, err := restored.ForkReplay(ctx, 2, &cursor)
	must(err)
	checkRefreshOutcomes(t, ctx, a, before, fork, interrupted)
	actual, err := fork.Revisions()
	must(err)
	original, err := restored.Revisions()
	must(err)
	if actual.Target != reopened[0].ID() || actual.Source != reopened[1].ID() || actual.Base == "" || original.Source == actual.Source || !slices.Equal(fork.Divergences, want) {
		t.Fatal("wrong replay lineage", actual, original)
	}
	x, err := fork.Groups(ctx, 2)
	must(err)
	y, err := restored.Groups(ctx, 2)
	must(err)
	if !reflect.DeepEqual(x, y) {
		t.Fatal("same final evidence yielded different judgments")
	}
	saved, err := restored.SaveCheckpoint(ctx, a)
	must(err)
	restored.Base = nil
	restored.ToSnapshot = "edited"
	again, err := restored.SaveCheckpoint(ctx, a)
	must(err)
	if saved != again {
		t.Fatal("mutable report changed checkpoint")
	}
	reader := replayReader{Reader: a, t: t}
	checkpoint, err := semantic.OpenReplayCheckpoint(ctx, reader, saved, 2)
	must(err)
	if checkpoint.Base == nil || !reflect.DeepEqual(checkpoint.Groups, y) {
		t.Fatal("wrong saved three-way comparison")
	}
	for _, missing := range []string{original.Snapshot, original.Target, original.Source, original.Base} {
		reader.missing = missing
		if id, err := restored.SaveCheckpoint(ctx, reader); err == nil || id != "" {
			t.Fatal("incomplete destination accepted")
		}
		if got, err := semantic.OpenReplayCheckpoint(ctx, reader, saved, 1); err == nil || got.Target != nil {
			t.Fatal("partial read")
		}
	}
	reloaded, err := semantic.OpenReplayCheckpoint(ctx, a, saved, 0)
	must(err)
	*reloaded.Target = *reloaded.Source
	alternative, err := reloaded.ForkReplay(ctx, 2, s)
	must(err)
	altIDs, err := alternative.Revisions()
	must(err)
	if altIDs != actual {
		t.Fatal("lost branch lineage after reload")
	}
	pause, err := interrupted.SaveCheckpoint(ctx, a)
	must(err)
	resume, err := semantic.ResumeExperimentReplay(ctx, a, pause, s)
	must(err)
	resumedIDs, err := resume.Revisions()
	must(err)
	if resumedIDs != original {
		t.Fatal("resume diverged")
	}
	t.Logf("restored three-way checkpoint: groups=%d direct and interrupted histories reproduced", len(y))
	after, err := fork.PlanRefresh(ctx, 100, false)
	must(err)
	if len(want) > 0 {
		key := want[0].Key
		traces, err := restored.ExplainCasesAt(ctx, 2, []string{key})
		if _, ok := review.Target.Explain(key); ok {
			must(err)
			old, err := review.Explain(key)
			must(err)
			if !reflect.DeepEqual(traces[0], old) {
				t.Fatal("lost historical evidence")
			}
		}
		if rows, err := restored.ExplainCasesAt(ctx, 1, []string{key}); err == nil || rows != nil {
			t.Fatal("invented absent case")
		}
	}
	for _, h := range []*branch.Branch{l, r} {
		current, err := branch.Open(ctx, a, h.Name())
		must(err)
		if current.ID() != h.ID() {
			t.Fatal("replay moved a named head")
		}
	}
	// Retain the receipt but add a local premise. It must not be copied
	// silently into an independent replay.
	extra, err := l.Fork(ctx, "extra-premise")
	must(err)
	data, ok := extra.Get("question")
	if !ok {
		t.Fatal("missing claim")
	}
	p, err := extra.Edit(ctx, "tester", func(v *dependency.View) ([]branch.Edit, error) {
		v.Position(review.Target.Hypothesis().Domain)
		return []branch.Edit{{Key: "question", Value: data}}, nil
	})
	must(err)
	extra, err = p.Apply(ctx)
	must(err)
	blocked, err := semantic.ReviewExperimentConflict(ctx, a, extra, r, "question", 0)
	must(err)
	if _, err := blocked.Recheck(ctx, s); !errors.Is(err, branch.ErrConflict) {
		t.Fatal("dropped local prerequisite", err)
	}
	t.Logf("historical fork matched direct replay: changed disagreements=%d requests=%d -> %d", len(want), len(before), len(after))
}

type replayReader struct {
	evidence.Reader
	t       *testing.T
	missing string
}

func (r replayReader) GetVersion(key string, seq uint64) (evidence.Version, bool, error) {
	if r.missing != "" && strings.HasSuffix(key, r.missing) {
		return evidence.Version{}, false, nil
	}
	return r.Reader.GetVersion(key, seq)
}
func (r replayReader) PutVersionedIf(string, uint64, []byte, int64, string, uint32) (uint64, bool, error) {
	r.t.Fatal("read-only replay attempted a write")
	return 0, false, nil
}

func checkRefreshOutcomes(t *testing.T, ctx context.Context, a evidence.Archive, before []belief.RefreshRequest, fork, interrupted semantic.ExperimentReplay) {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	selection := semantic.RefreshSelection{Budget: 100}
	outcomes, err := fork.ReviewRefresh(ctx, selection)
	must(err)
	lost, err := interrupted.ReviewRefresh(ctx, selection)
	must(err)
	if len(outcomes) != len(before) || len(lost) != len(before) {
		t.Fatal("lost previous queue")
	}
	counts := map[belief.Verdict]int{}
	for i, req := range before {
		if !reflect.DeepEqual(req, outcomes[i].Request) || len(outcomes[i].Outcomes) != len(req.Needs) {
			t.Fatal("plan changed")
		}
		for _, o := range lost[i].Outcomes {
			if o.RemainingAvailability != "" || !o.UnconfirmedAbsence || o.Withdrawn || o.FieldState != "" || o.Verdict != "" {
				t.Fatal("incomplete cut resolved a request", o)
			}
		}
		detail, err := fork.ExplainCases(ctx, []string{req.Key})
		must(err)
		for j, o := range outcomes[i].Outcomes {
			trace := detail[0].Target
			if trace.Revision != o.Revision {
				trace = detail[0].Source
			}
			if o.Previous != req.Needs[j] || trace.Revision != o.Revision || trace.Witness.Verdict != o.Verdict || o.Withdrawn || o.UnconfirmedAbsence {
				t.Fatal("wrong outcome", o)
			}
			if o.Verdict == belief.Unknown {
				if o.RemainingAvailability == "" || o.Remaining == nil || o.FieldState != semantic.FieldMissing {
					t.Fatal("lost gap", o)
				}
			} else if o.RemainingAvailability != "" || o.FieldState != semantic.FieldObserved || o.Remaining != nil {
				t.Fatal("unexpected field state", o)
			}
			counts[o.Verdict]++
		}
	}
	id, err := fork.SaveCheckpoint(ctx, a)
	must(err)
	saved, err := semantic.OpenReplayCheckpoint(ctx, replayReader{Reader: a, t: t}, id, 0)
	must(err)
	*saved.Source = *saved.Target
	reread, err := saved.ReviewRefresh(ctx, selection)
	must(err)
	if !reflect.DeepEqual(outcomes, reread) {
		t.Fatal("outcome changed on reopen")
	}
	selection.DiscoveryOnly = true
	train, err := saved.ReviewRefresh(ctx, selection)
	must(err)
	for _, row := range train {
		if belief.ValidationKey(row.Request.Key) {
			t.Fatal("validation leaked into refresh")
		}
	}
	t.Logf("prior requests=%d discovery requests=%d outcomes=%v", len(before), len(train), counts)
}
