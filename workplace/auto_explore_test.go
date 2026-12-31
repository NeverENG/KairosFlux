package workplace_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/branch"
	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

type autoRow struct{ key, text, doc string }

func autoFixture(t *testing.T, rows []autoRow, split int) (branch.Store, *branch.Branch, func() *evidence.Snapshot) {
	t.Helper()
	db, root, advance := autoStream(t, rows[:split])
	return db, root, func() *evidence.Snapshot { return advance(rows[split:]) }
}

func autoStream(t *testing.T, initial []autoRow) (branch.Store, *branch.Branch, func([]autoRow) *evidence.Snapshot) {
	t.Helper()
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return autoStreamCoverage(t, db, initial, true)
}

func autoStreamCoverage(t *testing.T, db *kf.Engine, initial []autoRow, complete bool) (branch.Store, *branch.Branch, func([]autoRow) *evidence.Snapshot) {
	t.Helper()
	ctx := t.Context()
	cuts := []evidence.Cut{{Name: "notes", Complete: complete}, {Name: "facts", Complete: complete}}
	sources := func(batch []autoRow, pos string) []evidence.Source {
		idx := map[string]int{}
		for i, r := range cuts[0].Refs {
			idx[r.Key] = i
		}
		for _, r := range batch {
			at, exists := idx[r.key]
			if !exists {
				idx[r.key] = len(cuts[0].Refs)
			}
			for i, value := range []string{r.text, r.doc} {
				c := &cuts[i]
				seq, err := db.PutVersioned(r.key, []byte(value), 1, c.Name, 1)
				if err != nil {
					t.Fatal(err)
				}
				pin := evidence.Pin(r.key, seq, []byte(value))
				if exists {
					c.Refs[at] = pin
				} else {
					c.Refs = append(c.Refs, pin)
				}
			}
		}
		cuts[0].Position, cuts[1].Position = pos, pos
		return []evidence.Source{{Cut: cuts[0], Reader: db}, {Cut: cuts[1], Reader: db}}
	}
	s, err := evidence.Capture(ctx, db, evidence.Scope{Name: "cases", Until: 3}, sources(initial, "1")...)
	if err != nil {
		t.Fatal(err)
	}
	root, err := branch.Create(ctx, db, "baseline", "owner", dependency.Input{Snapshot: s})
	if err != nil {
		t.Fatal(err)
	}
	cuts[0].Complete, cuts[1].Complete = true, true
	position := 1
	return db, root, func(batch []autoRow) *evidence.Snapshot {
		position++
		next, err := s.Advance(ctx, db, sources(batch, strconv.Itoa(position))...)
		if err != nil {
			t.Fatal(err)
		}
		s = next
		return next
	}
}
func autoQuery() semantic.Exploration {
	return semantic.Exploration{Domain: "notes", Target: "facts", Vocabulary: semantic.TextVocabulary{MinDocuments: 3, Limit: 24, MaxDistinct: 100000}, Policy: belief.Policy{MinDiscovery: 3, MinValidation: 1}, MaxPairs: 576, Samples: 2}
}

// Deliver a newer target cut while the domain still exposes the old keys.
// Both cuts come from the same append-only stream.
func targetAhead(t *testing.T, db branch.Store, q semantic.Exploration, old, latest *evidence.Snapshot) *branch.Branch {
	t.Helper()
	var inputs []evidence.Source
	for _, c := range old.Cuts() {
		if c.Name != q.Target {
			inputs = append(inputs, evidence.Source{Cut: c, Reader: db})
		}
	}
	for _, c := range latest.Cuts() {
		if c.Name == q.Target {
			inputs = append(inputs, evidence.Source{Cut: c})
		}
	}
	s, err := latest.Advance(t.Context(), db, inputs...)
	if err != nil {
		t.Fatal(err)
	}
	h, err := branch.Create(t.Context(), db, "ahead/"+s.ID(), "reader", dependency.Input{Snapshot: s})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func TestAutoExploreGit(t *testing.T) {
	repo := os.Getenv("KF_AUTO_REPO")
	if repo == "" {
		t.Skip("set KF_AUTO_REPO to a local repository")
	}
	ctx := t.Context()
	args := []string{"-C", repo, "log", "-z", "--reverse", "--topo-order", "--no-merges", "--format=%x00%H%x00%s%x00%b", "--name-status", "--no-renames"}
	if limit := os.Getenv("KF_AUTO_LIMIT"); limit != "" {
		n, err := strconv.Atoi(limit)
		if err != nil || n <= 0 {
			t.Fatal("invalid KF_AUTO_LIMIT")
		}
		args = append(args, fmt.Sprintf("--max-count=%d", n))
	}
	raw, err := exec.CommandContext(ctx, "git", append(args, "HEAD")...).Output()
	if err != nil {
		t.Fatal(err)
	}
	history, err := parseGitRows(raw)
	if err != nil {
		t.Fatal(err)
	}
	var rows []autoRow
	mode := os.Getenv("KF_AUTO_FACTS")
	q := autoQuery()
	lines := os.Getenv("KF_AUTO_JSON_TEXT") == "lines"
	q.JSONText = lines || os.Getenv("KF_AUTO_JSON_TEXT") == "1"
	for _, r := range history {
		doc := map[string]any{}
		if mode == "grouped" {
			// Each optional column contains paths for an observed change
			// kind. Do not invent empty lists for missing columns.
			groups := map[string][]string{}
			for i, kind := range r.status {
				groups[kind] = append(groups[kind], r.files[i])
			}
			doc["groups"] = groups
			doc["changes"] = r.entries()
		} else if mode == "items" {
			items := make([]map[string]bool, len(r.status))
			for i, status := range r.status {
				items[i] = map[string]bool{}
				for _, code := range gitChangeCodes {
					items[i][string(code)] = string(code) == status
				}
			}
			doc["changes"] = items
		} else if mode != "status" {
			doc["changes"] = r.entries()
		}
		if mode == "status" || mode == "mixed" {
			// The feed exposes the Git status alphabet regardless of observed values.
			flags := map[string]bool{}
			for _, code := range gitChangeCodes {
				flags[string(code)] = false
			}
			for _, code := range r.status {
				flags[code] = true
			}
			doc["status"] = flags
		}
		data, err := json.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		note := r.title
		if q.JSONText {
			fields := map[string]any{"subject": r.title, "body": r.body}
			if lines {
				fields["subject"] = []string{r.title}
				fields["body"] = strings.Split(r.body, "\n")
			}
			message, err := json.Marshal(map[string]any{"message": fields})
			if err != nil {
				t.Fatal(err)
			}
			note = string(message)
		}
		rows = append(rows, autoRow{r.key, note, string(data)})
	}
	split := len(rows) * 4 / 5
	db, root, advance := autoStream(t, rows[:split])
	report, err := q.InspectDiscovery(ctx, root.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("initial discovery %+v", report)
	screen := report.Screen
	if screen == nil || screen.Considered != screen.FewHits+screen.NoMiss+screen.TooSparse+screen.Eligible ||
		report.Outcomes != min(screen.Eligible, q.Vocabulary.Limit) || (screen.Closest == nil) != (report.Outcomes == screen.Considered) {
		t.Fatal(report, screen)
	}
	t.Logf("outcome screen %+v nearest=%+v", *screen, screen.Closest)
	if gap := screen.Closest; gap != nil {
		// Independently decode the selected predicate, including incomplete
		// observations, using the public schema rather than inference counts.
		miner, err := (semantic.ContextSchema{q.Target: {"probe": gap.Feature}}).Miner()
		if err != nil {
			t.Fatal(err)
		}
		counts := map[string]int{}
		var unknown []string
		for _, row := range rows[:split] {
			if belief.ValidationKey(row.key) {
				continue
			}
			fields, err := miner.Decode(q.Target, []byte(row.doc))
			if err != nil {
				t.Fatal(err)
			}
			counts[fields["probe"]]++
			if fields["probe"] == "" {
				unknown = append(unknown, row.key)
			}
		}
		slices.Sort(unknown)
		if g := screen.Guidance; g != nil {
			trigger, err := (semantic.ContextSchema{q.Domain: {"test": g.Trigger}}).Miner()
			if err != nil {
				t.Fatal(err)
			}
			views := root.Snapshot().Sources()
			var preferred, rest []string
			for _, key := range unknown {
				ref, _ := views[q.Domain].Lookup(key)
				data, err := root.Snapshot().Resolve(ref)
				if err != nil {
					t.Fatal(err)
				}
				fields, err := trigger.Decode(q.Domain, data)
				if err != nil {
					t.Fatal(err)
				}
				if fields["test"] == "true" {
					preferred = append(preferred, key)
				} else {
					rest = append(rest, key)
				}
			}
			if g.Prioritized == 0 || g.Prioritized != min(len(preferred), len(screen.Requests)) {
				t.Fatal(g)
			}
			unknown = append(preferred, rest...)
		}
		want := min(screen.ShortlistCost, uint64(q.Samples))
		if screen.ShortlistCost > uint64(len(unknown)) {
			want = 0
		}
		if screen.ShortlistCost < gap.MinAdditional {
			t.Fatal(screen, gap)
		}
		if uint64(len(screen.Requests)) != want {
			t.Fatal(screen.Requests, want)
		}
		views := root.Snapshot().Sources()
		for i, request := range screen.Requests {
			domain, _ := views[q.Domain].Lookup(unknown[i])
			target, _ := views[q.Target].Lookup(unknown[i])
			if request.Domain != domain || request.Target != target {
				t.Fatal(request)
			}
		}
		t.Logf("outcome checks=%d unknown=%d", len(screen.Requests), len(unknown))
		if counts["true"] != gap.Hits || counts["false"] != gap.Misses || counts[""] != gap.Unknown ||
			gap.MinNewCases+min(uint64(gap.Unknown), gap.MinAdditional) != gap.MinAdditional {
			t.Fatal(counts, gap)
		}
	}
	progress := checkOutcomeRecovery(t, db, root.Snapshot(), q, report)
	initial, pair, err := q.StartExploration(ctx, db, root, "reader", "trial", "prediction")
	if err != nil || !reflect.DeepEqual(initial, report) || (pair == nil) != (report.Opposed == 0) {
		t.Fatal(initial, report, err)
	}
	if pair == nil {
		// A sparse feed still has a meaningful next cut. Keep the original
		// policy and prefix and independently check the updated diagnosis.
		cut := advance(rows[split:])
		head, err := branch.Create(ctx, db, "updated", "reader", dependency.Input{Snapshot: cut})
		if err != nil {
			t.Fatal(err)
		}
		review, err := q.ReviewOutcomeChecks(ctx, root.Snapshot(), cut)
		if err != nil {
			t.Fatal(err)
		}
		ahead := targetAhead(t, db, q, root.Snapshot(), cut)
		early, err := q.InspectDiscovery(ctx, ahead.Snapshot())
		if err != nil || early.Snapshot != ahead.Snapshot().ID() {
			t.Fatal(early, err)
		}
		early.Snapshot = initial.Snapshot
		if !reflect.DeepEqual(early, initial) {
			t.Fatal(early, initial)
		}
		// Insertion, withdrawal and redelivery must not create new
		// diagnostics until the corresponding domain records arrive.
		feed := []*branch.Branch{root, ahead, root, ahead, head}
		var waits []semantic.DiscoveryReport
		resumed, pending, err := q.FollowExploration(ctx, db, root, "reader", "trial", "prediction", func(context.Context) (*branch.Branch, error) {
			if len(feed) == 0 {
				return nil, nil
			}
			item := feed[0]
			feed = feed[1:]
			return item, nil
		}, semantic.ExplorationObserver{Waiting: func(r semantic.DiscoveryReport) error { waits = append(waits, r); return nil }})
		next := review.Next
		if err != nil || pending.ID != "" || len(feed) != 0 || len(waits) == 0 || !reflect.DeepEqual(waits[0], initial) || (resumed == nil) != (next.Opposed == 0) {
			t.Fatal(waits, next, err)
		}
		changed := slices.ContainsFunc(rows[split:], func(r autoRow) bool { return !belief.ValidationKey(r.key) })
		if resumed == nil && changed {
			if len(waits) != 2 || !reflect.DeepEqual(waits[1], next) {
				t.Fatal(waits, next)
			}
		} else if len(waits) != 1 {
			t.Fatal(waits)
		}
		if resumed != nil && (resumed.Heads[0] == nil || resumed.Heads[1] == nil || resumed.Disagreements < 1 || resumed.Disagreements > next.Opposed) {
			t.Fatal(resumed)
		}
		if resumed != nil {
			for _, h := range resumed.Heads {
				if h.Snapshot().ID() != cut.ID() {
					t.Fatal(h.Snapshot().ID(), cut.ID())
				}
			}
		}
		t.Logf("auto rows=%d initial=%d waiting=true resumed=%t outcomes=%d trials=%d opposed=%d earlyTargets=%d", len(rows), split, resumed != nil, next.Outcomes, next.Trials, next.Opposed, len(rows)-split)
		return
	}
	result := *pair
	if result.Disagreements < 1 || report.Opposed < result.Disagreements {
		t.Fatal(report, result.Disagreements)
	}
	if progress != nil {
		selected := result.Choices[0].With.Rule.Then.Field == progress.Field || result.Choices[1].With.Rule.Then.Field == progress.Field
		if progress.Selected != selected || selected && progress.Opposed < result.Disagreements {
			t.Fatal(progress, result.Choices)
		}
	}
	checkControlChallenge(t, db, root.Snapshot(), result.Heads[0], q)
	if len(result.OriginExamples.Keys()) != 0 {
		t.Fatal("initial exploration has no prior evidence")
	}
	mid := split + (len(rows)-split)/2
	middle := advance(rows[split:mid])
	partial, err := result.Review.Recheck(ctx, middle)
	if err != nil {
		t.Fatal(err)
	}
	saved, err := partial.SaveCheckpoint(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	cut := advance(rows[mid:])
	head, err := branch.Create(ctx, db, "updated", "reader", dependency.Input{Snapshot: cut})
	if err != nil {
		t.Fatal(err)
	}
	// Switch to a newly selected pair before its first replay. This is
	// separate from continuing the initial pair from a replay checkpoint.
	midRoot, err := branch.Create(ctx, db, "middle", "reader", dependency.Input{Snapshot: middle})
	if err != nil {
		t.Fatal(err)
	}
	firstStep, err := result.Review.ExploreNext(ctx, db, midRoot, q, "reader", "first-step", "prediction")
	if err != nil {
		t.Fatal(err)
	}
	decision, err := firstStep.NextStudy()
	if err != nil {
		t.Fatal(err)
	}
	nextStep, err := firstStep.ExploreNext(ctx, db, head, q, "reader", "second-step", "prediction")
	if err != nil {
		t.Fatal(err)
	}
	manual := firstStep.Replay.ExploreNext
	if decision.FollowChallenge {
		manual = firstStep.Competition.Review.ExploreNext
	}
	retryStep := q
	retryStep.ReuseExact = true
	expectedStep, err := manual(ctx, db, head, retryStep, "reader", "second-step", "prediction")
	if err != nil {
		t.Fatal(err)
	}
	checkResume(t, nextStep, expectedStep)
	studyID, err := firstStep.SaveStudyCheckpoint(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	continuedStudy, err := semantic.ResumeStudy(ctx, db, studyID, head, retryStep, "reader", "second-step", "prediction")
	if err != nil {
		t.Fatal(err)
	}
	// Replay the stream with duplicates. The saved lineage must match
	// manual continuation despite a different fork namespace.
	streamed, err := retryStep.FollowStudy(ctx, db, studyID, "reader", "stream", "prediction", studyFeed(midRoot, head, head), nil)
	if err != nil {
		t.Fatal(err)
	}
	expectedID, err := continuedStudy.SaveStudyCheckpoint(ctx, db)
	if err != nil || streamed.ID != expectedID {
		t.Fatal(streamed.ID, expectedID, err)
	}
	checkResume(t, streamed.Step, continuedStudy)
	var chain []string
	initialPair, final, err := retryStep.FollowExploration(ctx, db, root, "reader", "continuous", "prediction", studyFeed(root, midRoot, midRoot, head, head), semantic.ExplorationObserver{
		Advanced: func(p semantic.StudyProgress) error { chain = append(chain, p.ID); return nil },
	})
	if err != nil || initialPair == nil || !reflect.DeepEqual(initialPair.Choices, result.Choices) || !slices.Equal(chain, []string{studyID, expectedID}) || final.ID != expectedID {
		t.Fatal("continuous exploration diverged", chain, err)
	}
	checkInitialTasks(t, db, initialPair, firstStep.Replay, final.ID, 2)
	// Replay only the successor feed, without repeating selection.
	recovered, err := retryStep.FollowInitial(ctx, db, initialPair.InitialID, "reader", "continuous", "prediction", studyFeed(root, midRoot, head), nil)
	if err != nil || recovered.ID != expectedID {
		t.Fatal(recovered.ID, expectedID, err)
	}
	checkResume(t, recovered.Step, continuedStudy)
	checkResume(t, final.Step, continuedStudy)
	t.Logf("study stream mode=%s counterexamples=%d", streamed.Step.Mode, len(streamed.Step.Replay.Counterexamples))
	checkResume(t, continuedStudy, nextStep)
	checkStudyLineage(t, db, studyID, continuedStudy, nextStep)
	checkActiveStudy(t, db, studyID, firstStep)
	view, err := semantic.OpenStudyCounterexamples(ctx, db, studyID)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := view.PlanDiscoveryRefresh(ctx, q.Vocabulary.Limit)
	if err != nil {
		t.Fatal(err)
	}
	rechecked, err := continuedStudy.Replay.ReviewRefresh(ctx, semantic.RefreshSelection{Budget: q.Vocabulary.Limit, DiscoveryOnly: true})
	if err != nil || len(rechecked) != len(plan) {
		t.Fatal(err, len(rechecked), len(plan))
	}
	for i, row := range rechecked {
		if row.PreviousAvailability != plan[i].Availability || !reflect.DeepEqual(row.Request, plan[i].Request) {
			t.Fatal("wrong selected refresh after resume")
		}
	}
	remaining := map[belief.GapAvailability]int{}
	inventory := cut.Sources()
	for _, row := range rechecked {
		for _, outcome := range row.Outcomes {
			var want belief.GapAvailability
			if gap := outcome.Remaining; gap != nil {
				source := inventory[gap.Source]
				if _, ok := source.Lookup(row.Request.Key); ok {
					want = belief.GapFieldUnavailable
				} else if source.Complete() {
					want = belief.GapRecordAbsent
				} else {
					want = belief.GapRecordUnconfirmed
				}
				remaining[want]++
			}
			if outcome.RemainingAvailability != want {
				t.Fatal(outcome, want)
			}
		}
	}
	t.Logf("selected refresh rechecked=%d remaining=%v", len(rechecked), remaining)
	t.Logf("study mode=%s follow=%t matches=%d prior=%+v next=%s changes=%d", firstStep.Mode, decision.FollowChallenge, decision.NewMatches, decision.PriorSupport, nextStep.Mode, len(nextStep.Replay.Counterexamples))
	selection := q
	selection.Since = root.Snapshot()
	selected, err := selection.Run(ctx, db, midRoot, "reader", "selected", "prediction")
	if err == nil {
		id, err := selected.SaveOriginCheckpoint(ctx, db)
		if err != nil {
			t.Fatal(err)
		}
		continued, err := semantic.ResumeOriginExploration(ctx, db, id, head, q, "reader", "continued", "prediction")
		if err != nil {
			t.Fatal(err)
		}
		retry := q
		retry.ReuseExact = true
		direct, err := selected.Review.ExploreNext(ctx, db, head, retry, "reader", "continued", "prediction")
		if err != nil {
			t.Fatal(err)
		}
		checkResume(t, continued, direct)
		if continued.Replay.FromSnapshot != middle.ID() {
			t.Fatal("wrong baseline")
		}
		t.Logf("origin continuation mode=%s updates=%d new=%d", continued.Mode, len(continued.Replay.Counterexamples), continued.Competition.NewDisagreements)
	} else if !errors.Is(err, semantic.ErrNoCompetition) {
		t.Fatal(err)
	}
	resumed, err := semantic.ResumeExploration(ctx, db, saved, head, q, "reader", "resumed", "prediction")
	if err != nil {
		t.Fatal(err)
	}
	reuse := q
	reuse.ReuseExact = true
	live, err := partial.ExploreNext(ctx, db, head, reuse, "reader", "resumed", "prediction")
	if err != nil {
		t.Fatal(err)
	}
	rounds := checkHistory(t, db, result.Review, partial, resumed.Replay)
	t.Logf("rounds updates=%d/%d", len(rounds[0].Updates), len(rounds[1].Updates))
	checkResume(t, resumed, live)
	t.Logf("resume cuts=%d/%d/%d mode=%s updates=%d", split, mid, len(rows), resumed.Mode, len(resumed.Replay.Counterexamples))
	automatic, err := result.Review.ExploreNext(ctx, db, head, q, "reader", "auto", "prediction")
	if err != nil {
		t.Fatal(err)
	}
	if automatic.Mode != semantic.RecheckedOnly {
		retry := q
		retry.ReuseExact = true
		again, err := result.Review.ExploreNext(ctx, db, head, retry, "reader", "auto", "prediction")
		if err != nil || again.Mode != automatic.Mode {
			t.Fatal("retry failed", err)
		}
		for i, h := range again.Competition.Heads {
			if h.ID() != automatic.Competition.Heads[i].ID() {
				t.Fatal("retry changed head")
			}
		}
		t.Log("retry retained both exact commits")
	}
	// Delayed collection still refers to the original page. Compare
	// every reply against independent one-hop evaluations on each cut.
	originView, err := semantic.OpenInitialCounterexamples(ctx, db, initialPair.InitialID)
	if err != nil {
		t.Fatal(err)
	}
	var start semantic.StudyRefreshCursor
	for {
		series, err := resumed.Replay.RefreshPageHistory(ctx, originView, start, 3, 2)
		if err != nil || len(series) != 2 {
			t.Fatal(len(series), err)
		}
		for i, direct := range []semantic.ExperimentReplay{partial, automatic.Replay} {
			want, err := direct.ReviewRefreshPage(ctx, originView, start, 3)
			if err != nil || want.From != series[i].From || want.To.Snapshot != series[i].To.Snapshot || want.Next != series[i].Next || want.Total != series[i].Total || len(want.Reviews) != len(series[i].Reviews) {
				t.Fatal(i, err)
			}
			for j, row := range want.Reviews {
				if len(row.Outcomes) != len(series[i].Reviews[j].Outcomes) {
					t.Fatal("missing outcomes")
				}
				for k := range row.Outcomes {
					// Judgment IDs include the path, even on identical cuts.
					row.Outcomes[k].Revision = series[i].Reviews[j].Outcomes[k].Revision
				}
			}
			if !reflect.DeepEqual(want.Reviews, series[i].Reviews) {
				t.Fatal("different delayed outcomes", i)
			}
		}
		start = series[0].Next
		if start == (semantic.StudyRefreshCursor{}) {
			t.Logf("tracked requests=%d rounds=%d", series[0].Total, len(series))
			break
		}
	}
	replay := automatic.Replay
	if automatic.Competition.Origins != (semantic.DisagreementOrigins{PreviouslyUnaligned: automatic.Competition.NewDisagreements}) {
		t.Fatal("append-only changes misclassified", automatic.Competition.Origins)
	}
	if automatic.Competition.NewDisagreements > 0 {
		examples := automatic.Competition.OriginExamples
		if examples.PreviouslyUnaligned != automatic.Competition.ExampleKey || len(examples.Keys()) != 1 {
			t.Fatal("wrong append witness", examples)
		}
		checkOriginWitnesses(t, db, automatic.Competition)
	}
	t.Logf("origins=%+v", automatic.Competition.Origins)
	t.Logf("autonomous mode=%s ranked=%d new=%d coverageFallback=%t", automatic.Mode, automatic.Competition.RankedCases, automatic.Competition.NewDisagreements, automatic.Competition.CoverageFallback)
	expected := map[string]bool{}
	for _, side := range []belief.Impact{replay.Target, replay.Source} {
		for _, c := range side.Changes {
			if c.After == belief.Contradicts && !belief.ValidationKey(c.Key) {
				expected[c.Key] = true
			}
		}
	}
	joint := 0
	for _, update := range replay.Counterexamples {
		if !expected[update.Key] || update.Before != (belief.VerdictPair{}) {
			t.Fatal(update)
		}
		if update.After.Left == belief.Contradicts && update.After.Right == belief.Contradicts {
			joint++
		}
		delete(expected, update.Key)
	}
	if len(expected) > 0 {
		t.Fatal("missed counterexamples", len(expected))
	}
	checkpoint, err := replay.SaveCheckpoint(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	restored, err := semantic.OpenReplayCheckpoint(ctx, db, checkpoint, 0)
	if err != nil {
		t.Fatal(err)
	}
	updates, err := restored.CounterexampleUpdates(ctx)
	if err != nil || !slices.Equal(updates, replay.Counterexamples) {
		t.Fatal("checkpoint delta mismatch", err)
	}
	t.Logf("auto rows=%d initial=%d disagreements=%d changes=%d joint=%d", len(rows), split, result.Disagreements, len(updates), joint)
	for i, b := range []*belief.Belief{result.Review.Target, result.Review.Source} {
		trial := result.Choices[i]
		delta := []belief.Impact{replay.Target, replay.Source}[i]
		var found []string
		for _, c := range delta.Changes {
			if c.After == belief.Contradicts {
				found = append(found, c.Key)
			}
		}
		if delta.Reused != split || len(delta.Checked) != len(rows)-split {
			t.Fatalf("unexpected replay reused=%d checked=%d", delta.Reused, len(delta.Checked))
		}
		example := ""
		if w := b.Counterexamples(1); len(w) > 0 {
			example = w[0].Key
		}
		t.Logf("auto %s -> %s gap=%.3f verification=%+v example=%s checked=%d new exceptions=%d %v", trial.With.Rule.If.Field, trial.With.Rule.Then.Field, trial.Difference(), b.Verification(), example, len(delta.Checked), len(found), found[:min(1, len(found))])
	}
	q.Since = root.Snapshot()
	focused := q
	if limit := os.Getenv("KF_AUTO_FOCUS_LIMIT"); limit != "" {
		n, err := strconv.Atoi(limit)
		if err != nil || n < 1 {
			t.Fatal("invalid focus limit")
		}
		focused.Vocabulary.Limit = n
	}
	focused.Focus, err = restored.CounterexampleFocus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	alternative, err := focused.Run(ctx, db, head, "reader", "counterexamples", "prediction")
	if focused.Vocabulary == q.Vocabulary {
		if (err == nil) != (automatic.Mode == semantic.ChallengedPrediction) {
			t.Fatal("incorrect exploration mode", automatic.Mode, err)
		}
		if err == nil && alternative.ExampleKey != automatic.Competition.ExampleKey {
			t.Fatal("different witness after checkpoint")
		}
	}
	if err == nil {
		x, _, err := semantic.OpenExperiment(ctx, db, alternative.Heads[0], "prediction")
		if err != nil || len(x.Schema[q.Domain]) > focused.Vocabulary.Limit || len(x.Schema[q.Target]) > focused.Vocabulary.Limit {
			t.Fatal("focus budget", err)
		}
		if a := alternative.FocusAttempts; a[0].Evaluated {
			for _, attempt := range a {
				if attempt.Score > attempt.Ceiling || attempt.ReferenceRevision != restored.Target.ID() && attempt.ReferenceRevision != restored.Source.ID() {
					t.Fatal(attempt)
				}
				if attempt.Selected && (!attempt.Evaluated || attempt.NewMatches != alternative.NewDisagreements || attempt.PriorSupport != alternative.PriorSupport) {
					t.Fatal(attempt)
				}
			}
			if a[0].Selected == a[1].Selected || a[1].Evaluated != (a[0].Score < a[1].Ceiling) {
				t.Fatal(a)
			}
			probe := focused
			probe.Focus = nil
			step, err := result.Review.ExploreNext(ctx, db, head, probe, "reader", "focus-audit", "prediction")
			if err != nil {
				t.Fatal(err)
			}
			checkFocusArchive(t, db, step, a)
			t.Logf("focus scores=%g/%g ceiling=%g second evaluated=%t", a[0].Score, a[1].Score, a[1].Ceiling, a[1].Evaluated)
		}
		t.Logf("focused schema domain=%d target=%d", len(x.Schema[q.Domain]), len(x.Schema[q.Target]))
		if alternative.RankedCases != len(updates) || !slices.ContainsFunc(updates, func(u belief.CounterexampleUpdate) bool { return u.Key == alternative.ExampleKey }) {
			t.Fatal("unrelated witness")
		}
		trace, err := alternative.Review.Explain(alternative.ExampleKey)
		if err != nil || trace.Target.Witness.Verdict != belief.Contradicts || trace.Source.Witness.Verdict != belief.Supports {
			t.Fatal(trace, err)
		}
		var prior belief.Counts
		for _, g := range alternative.Review.Groups {
			if g.Target != belief.Supports {
				continue
			}
			n := g.Count - g.Validation
			switch g.Source {
			case belief.Supports:
				prior.Supports += n
			case belief.Contradicts:
				prior.Contradicts += n
			case belief.Unknown:
				prior.Unknown += n
			default:
				t.Fatal("different trigger", g)
			}
		}
		if prior != alternative.PriorSupport {
			t.Fatal("support audit mismatch", prior, alternative.PriorSupport)
		}
		t.Logf("alternative prior=%+v verification=%+v", prior, alternative.Review.Source.Verification())
		t.Logf("counterexample %s -> %s vs %s ranked=%d new=%d key=%s", alternative.Choices[0].With.Rule.If.Field, alternative.Choices[0].With.Rule.Then.Field, alternative.Choices[1].With.Rule.Then.Field, alternative.RankedCases, alternative.NewDisagreements, alternative.ExampleKey)
	} else if errors.Is(err, semantic.ErrNoCompetition) {
		t.Log("no alternative for counterexamples")
	} else {
		t.Fatal(err)
	}
	follow, err := q.Run(ctx, db, head, "reader", "changed", "prediction")
	if errors.Is(err, semantic.ErrNoCompetition) {
		t.Log("no new discovery disagreement")
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	if follow.NewDisagreements < 1 || belief.ValidationKey(follow.ExampleKey) {
		t.Fatal("invalid focus")
	}
	if _, ok := q.Since.Sources()[q.Domain].Lookup(follow.ExampleKey); ok {
		t.Fatal("old example on append-only data")
	}
	trace, err := follow.Review.Explain(follow.ExampleKey)
	if err != nil {
		t.Fatal(err)
	}
	if q.JSONText {
		for _, side := range []semantic.InterpretationTrace{trace.Target, trace.Source} {
			if side.If.Observed == nil || !strings.HasPrefix(side.If.Observed.Path, "/message/") {
				t.Fatal("unscoped domain evidence", side.If)
			}
			if lines && (!side.If.Feature.Any || side.If.Observed.Items < 1 || side.If.Observed.Partial) {
				t.Fatal("missing line evidence", side.If)
			}
		}
	}
	if mode == "items" {
		i := slices.IndexFunc(history, func(r commitRow) bool { return r.key == follow.ExampleKey })
		if i < split {
			t.Fatal("missing new witness")
		}
		statuses := history[i].status
		for _, side := range []semantic.InterpretationTrace{trace.Target, trace.Source} {
			if side.Then == nil || side.Then.Observed == nil {
				t.Fatal("missing array evidence")
			}
			o := side.Then.Observed
			hit := slices.Contains(statuses, strings.TrimPrefix(o.ItemPath, "/"))
			if o.Items != len(statuses) || o.Partial || o.Value != strconv.FormatBool(hit) || o.Sample != o.Value {
				t.Fatal("archived trace differs from Git", o)
			}
		}
	}
	var ranked, total int
	for i, r := range rows {
		if !belief.ValidationKey(r.key) {
			total++
			if i >= split {
				ranked++
			}
		}
	}
	if follow.RankedCases != ranked {
		t.Fatalf("ranked %d, want %d", follow.RankedCases, ranked)
	}
	t.Logf("ranked %d of %d discovery rows", ranked, total)
	t.Logf("focus %s -> %s vs %s new=%d total=%d key=%s", follow.Choices[0].With.Rule.If.Field, follow.Choices[0].With.Rule.Then.Field, follow.Choices[1].With.Rule.Then.Field, follow.NewDisagreements, follow.Disagreements, follow.ExampleKey)

}

// Withhold whole discovery records and restore their actual values. The
// inferred predicate may change between cuts. No holdout is replayed.
func checkOutcomeRecovery(t *testing.T, db branch.Store, cut *evidence.Snapshot, q semantic.Exploration, expected semantic.DiscoveryReport) *semantic.OutcomeProgress {
	t.Helper()
	var sources []evidence.Source
	for _, c := range cut.Cuts() {
		if c.Name == q.Target {
			c.Complete = false
			n := 0
			c.Refs = slices.DeleteFunc(c.Refs, func(ref evidence.Ref) bool {
				if belief.ValidationKey(ref.Key) {
					return false
				}
				n++
				return n%4 == 0
			})
		}
		sources = append(sources, evidence.Source{Cut: c})
	}
	partial, err := cut.Advance(t.Context(), db, sources...)
	if err != nil {
		t.Fatal(err)
	}
	var streamed []semantic.GuidanceExample
	review, err := q.ObserveOutcomeChecks(t.Context(), partial, cut, semantic.GuidanceObserver{
		Unrequested: func(x semantic.GuidanceExample) error { streamed = append(streamed, x); return nil },
	})
	if err != nil || !reflect.DeepEqual(review.Next, expected) || review.Previous.Snapshot != partial.ID() ||
		len(review.Results) != len(review.Previous.Screen.Requests) {
		t.Fatal(review, err)
	}
	if review.Previous.Screen.Closest == nil {
		if review.Reassessed != nil || review.Progress != nil || review.RequestedOnly != nil || review.WithoutResolved != nil {
			t.Fatal(review.Reassessed)
		}
		t.Log("outcome replay no gap")
		return nil
	}
	feature := review.Previous.Screen.Closest.Feature
	miner, err := (semantic.ContextSchema{q.Target: {"probe": feature}}).Miner()
	if err != nil {
		t.Fatal(err)
	}
	// Independently recount the frozen predicate, even if the current
	// shortlist replaced it or there was no request budget.
	counts := map[string]int{}
	err = belief.Explore(t.Context(), cut, q.Domain, func(c *belief.Case) error {
		raw, ok := c.Payload(q.Target)
		if !ok {
			counts[""]++
			return nil
		}
		fields, err := miner.Decode(q.Target, raw)
		if err != nil {
			return err
		}
		counts[fields["probe"]]++
		return nil
	})
	a := review.Reassessed
	if err != nil || a == nil || a.Feature != feature || a.Hits != counts["true"] || a.Misses != counts["false"] || a.Unknown != counts[""] {
		t.Fatal(a, counts, err)
	}
	p := review.Progress
	if p == nil || p.Feature != feature || p.Field != "" && a.MinAdditional != 0 ||
		p.Positive > expected.Positive || p.Trials > expected.Trials || p.Opposed > expected.Opposed {
		t.Fatal(p, a)
	}
	t.Logf("outcome priority cost=%d requests=%d", review.Previous.Screen.ShortlistCost, len(review.Results))
	t.Logf("outcome progress shortlisted=%t positive=%d trials=%d opposed=%d selected=%t", p.Field != "", p.Positive, p.Trials, p.Opposed, p.Selected)
	t.Logf("outcome gap before=%d after=%d hits=%d misses=%d unknown=%d", review.Previous.Screen.Closest.MinAdditional, a.MinAdditional, a.Hits, a.Misses, a.Unknown)
	statuses := map[semantic.OutcomeStatus]int{}
	for i, result := range review.Results {
		if result.Request != review.Previous.Screen.Requests[i] || result.Current.Domain != result.Request.Domain ||
			result.Current.Target.Key != result.Request.Domain.Key || belief.ValidationKey(result.Request.Domain.Key) {
			t.Fatal(result)
		}
		raw, err := cut.Resolve(result.Current.Target)
		if err != nil {
			t.Fatal(err)
		}
		fields, err := miner.Decode(q.Target, raw)
		if err != nil {
			t.Fatal(err)
		}
		want := map[string]semantic.OutcomeStatus{"true": semantic.OutcomeHit, "false": semantic.OutcomeMiss, "": semantic.OutcomePending}
		if result.Status != want[fields["probe"]] {
			t.Fatal(result, fields)
		}
		statuses[result.Status]++
	}
	old, projected := review.Previous.Screen, review.RequestedOnly
	hits, misses := statuses[semantic.OutcomeHit], statuses[semantic.OutcomeMiss]
	if projected == nil || projected.Hits != old.Closest.Hits+hits || projected.Misses != old.Closest.Misses+misses ||
		projected.Unknown != old.Closest.Unknown-hits-misses || projected.ShortlistCost > old.ShortlistCost {
		t.Fatal(projected, old, statuses)
	}
	// Independently test all three requirements for the original cutoff.
	cleared := hits >= old.ShortlistMinHits && projected.Misses > 0 &&
		projected.Hits+projected.Misses >= 2*q.Policy.MinDiscovery
	if cleared != (projected.ShortlistCost == 0) {
		t.Fatal(projected, old, statuses)
	}
	masked := review.WithoutResolved
	if masked == nil || masked.Hits != a.Hits-hits || masked.Misses != a.Misses-misses ||
		masked.Unknown != a.Unknown+hits+misses {
		t.Fatal(masked, a, statuses)
	}
	qualifies := func(h, m int) bool {
		return h >= p.HitFloor && m > 0 && h+m >= 2*q.Policy.MinDiscovery
	}
	if qualifies(a.Hits, a.Misses) != (p.Field != "") || qualifies(masked.Hits, masked.Misses) != (masked.ShortlistCost == 0) {
		t.Fatal(masked, a, p)
	}
	t.Logf("outcome masked remaining=%d actualIncluded=%t", masked.ShortlistCost, p.Field != "")
	t.Logf("outcome isolated remaining=%d actualIncluded=%t", projected.ShortlistCost, p.Field != "")
	if g := old.Guidance; g != nil {
		// Check incremental guidance counts against a fresh discovery-only
		// pass with the frozen predicate definitions, outside the shortlist.
		c := review.GuidanceContrast
		if c == nil || c.Rule.If.Field != g.Field {
			t.Fatal(c, g)
		}
		schema := semantic.ContextSchema{
			q.Domain: {c.Rule.If.Field: g.Trigger},
			q.Target: {c.Rule.Then.Field: feature},
		}
		probe, err := schema.Miner()
		if err != nil {
			t.Fatal(err)
		}
		prior := partial.Sources()
		requested := map[string]bool{}
		for _, request := range old.Requests {
			requested[request.Domain.Key] = true
		}
		var unexpected []string
		existingFailures := map[string]bool{}
		pairs := map[[2]string]int{}
		_, err = probe.ObserveAlignedContrasts(t.Context(), cut, q.Domain, q.Target, q.Policy.MinDiscovery, 1,
			func(key string, left, right map[string]string) {
				if _, known := prior[q.Target].Lookup(key); !known && !requested[key] &&
					left[c.Rule.If.Field] == "true" && right[c.Rule.Then.Field] == "false" {
					unexpected = append(unexpected, key)
				}
				if _, known := prior[q.Target].Lookup(key); known && left[c.Rule.If.Field] == "true" && right[c.Rule.Then.Field] == "false" {
					existingFailures[key] = true
				}
				pairs[[2]string{left[c.Rule.If.Field], right[c.Rule.Then.Field]}]++
			})
		if err != nil || c.TriggerHits != pairs[[2]string{"true", "true"}] || c.TriggerMisses != pairs[[2]string{"true", "false"}] ||
			c.ControlHits != pairs[[2]string{"false", "true"}] || c.ControlMisses != pairs[[2]string{"false", "false"}] ||
			c.TriggerHits+c.TriggerMisses+c.ControlHits+c.ControlMisses+c.Unpaired != expected.Screen.DiscoveryCases {
			t.Fatal(c, pairs, err)
		}
		t.Logf("guidance contrast=%s trigger=%d/%d controls=%d/%d unpaired=%d", c.Status, c.TriggerHits, c.TriggerHits+c.TriggerMisses, c.ControlHits, c.ControlHits+c.ControlMisses, c.Unpaired)
		// Only target records were withheld, so the original prioritized
		// prefix still has true triggers. Fallback cases must not count.
		verdicts := map[belief.Verdict]int{}
		for i, r := range review.Results {
			if i < g.Prioritized {
				want := map[semantic.OutcomeStatus]belief.Verdict{
					semantic.OutcomeHit: belief.Supports, semantic.OutcomeMiss: belief.Contradicts,
					semantic.OutcomePending: belief.Unknown,
				}
				if r.GuidanceVerdict != want[r.Status] {
					t.Fatal(r)
				}
			} else if r.GuidanceVerdict != belief.Outside && r.GuidanceVerdict != belief.Unknown {
				t.Fatal(r)
			}
			verdicts[r.GuidanceVerdict]++
		}
		d := review.GuidanceChanges
		if d == nil || d.Exited != 0 || d.EnteredFrom != (semantic.GuidanceStates{Unknown: len(unexpected) + verdicts[belief.Contradicts]}) || d.EnteredRequested != verdicts[belief.Contradicts] ||
			d.EnteredUnrequested != len(unexpected) || len(d.Examples) != min(q.Samples, len(unexpected)) ||
			g.TriggerMisses+d.EnteredRequested+d.EnteredUnrequested != c.TriggerMisses {
			t.Fatal(d, unexpected, verdicts)
		}
		current := cut.Sources()
		if len(streamed) != len(unexpected) || !slices.Equal(d.Examples, streamed[:len(d.Examples)]) {
			t.Fatal(d, streamed)
		}
		for i, x := range streamed {
			domain, _ := current[q.Domain].Lookup(unexpected[i])
			target, _ := current[q.Target].Lookup(unexpected[i])
			if x.Prior != belief.Unknown || x.Before.Domain != domain || x.Before.Target != (evidence.Ref{}) || x.After.Domain != domain || x.After.Target != target {
				t.Fatal(x, unexpected[i])
			}
		}
		t.Logf("guided changes requested=%d unrequested=%d examples=%d", d.EnteredRequested, d.EnteredUnrequested, len(d.Examples))
		t.Logf("guided requests=%d verdicts=%v", g.Prioritized, verdicts)
		// Replay a separate incomplete cut: remove prior contradictions
		// and the first guided key while retaining their outcomes. Missing
		// membership must not be reported as a negative trigger.
		removed := review.Results[0].Request.Domain.Key
		var incomplete []evidence.Source
		for _, c := range cut.Cuts() {
			if c.Name == q.Domain {
				c.Complete = false
				c.Refs = slices.DeleteFunc(c.Refs, func(ref evidence.Ref) bool { return ref.Key == removed || existingFailures[ref.Key] })
			}
			incomplete = append(incomplete, evidence.Source{Cut: c})
		}
		without, err := cut.Advance(t.Context(), db, incomplete...)
		if err != nil {
			t.Fatal(err)
		}
		var gaps []semantic.GuidanceGap
		again, err := q.ObserveOutcomeChecks(t.Context(), partial, without, semantic.GuidanceObserver{
			Recheck: func(gap semantic.GuidanceGap) error { gaps = append(gaps, gap); return nil },
		})
		if err != nil || len(again.Results) != len(review.Results) {
			t.Fatal(again, err)
		}
		first := again.Results[0]
		if first.Status != semantic.OutcomeGone || first.GuidanceVerdict != "" || first.Current.Target != review.Results[0].Current.Target ||
			!slices.Equal(again.Results[1:], review.Results[1:]) {
			t.Fatal(again.Results)
		}
		exits := semantic.GuidanceStates{Absent: len(existingFailures)}
		lost := again.GuidanceChanges
		if lost.ExitedTo != exits || lost.Exited != exits.Absent || lost.RecheckCount != exits.Absent ||
			len(gaps) != exits.Absent || len(lost.Rechecks) != min(q.Samples, exits.Absent) ||
			!slices.Equal(lost.Rechecks, gaps[:len(lost.Rechecks)]) || d.RecheckCount != 0 {
			t.Fatal(lost, exits)
		}
		for _, task := range gaps {
			key := task.Before.Domain.Key
			if task.Missing.Source != q.Domain || task.Missing.Field != g.Field || task.Availability != belief.GapRecordUnconfirmed ||
				!existingFailures[key] || task.After.Domain.Seq != 0 || task.After.Target.Key != key {
				t.Fatal(task)
			}
			delete(existingFailures, key)
			if _, err := partial.Resolve(task.Before.Target); err != nil {
				t.Fatal(err)
			}
			if _, err := without.Resolve(task.After.Target); err != nil {
				t.Fatal(err)
			}
		}
		n := 0
		followed, err := q.FollowGuidanceRechecks(t.Context(), partial, without, cut, func(row semantic.GuidanceResolution) error {
			if n >= len(gaps) || row.Request != gaps[n] || row.Pending != nil || row.Verdict != belief.Contradicts || row.Current != gaps[n].Before {
				t.Fatal(n, row)
			}
			n++
			return nil
		})
		if err != nil || n != len(gaps) || followed.Confirmed != len(gaps) || followed.Pending != 0 || followed.Current != cut.ID() {
			t.Fatal(followed, err)
		}
		t.Logf("guidance recovered=%d", followed.Confirmed)
		t.Logf("guided stream examples=%d rechecks=%d", len(streamed), len(gaps))
		t.Logf("guided origins unknown=%d masked exits=%d", d.EnteredFrom.Unknown, exits.Absent)
	} else {
		if review.GuidanceContrast != nil || review.GuidanceChanges != nil {
			t.Fatal(review.GuidanceContrast)
		}
		for _, r := range review.Results {
			if r.GuidanceVerdict != "" {
				t.Fatal(r)
			}
		}
	}
	t.Logf("outcome replay results=%v changed=%t", statuses, expected.Screen.Closest == nil || feature != expected.Screen.Closest.Feature)
	return p
}

func TestGuidedOutcomeChecks(t *testing.T) {
	var rows []autoRow
	for i := 0; len(rows) < 16; i++ {
		key := fmt.Sprintf("%05d", i)
		if belief.ValidationKey(key) {
			continue
		}
		n := len(rows)
		text := "normal"
		if n >= 10 {
			text = "alert"
		}
		doc := map[string]bool{"top": n < 8, "second": n < 5}
		if n >= 3 && n != 15 {
			doc["third"] = n >= 10 && n < 14
		}
		raw, err := json.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		rows = append(rows, autoRow{key, text, string(raw)})
	}
	// Keep holdout outcomes out of the guidance and its support counts.
	for i := 0; ; i++ {
		key := fmt.Sprintf("%05d", i)
		if belief.ValidationKey(key) {
			rows = append(rows, autoRow{key, "alert", `{"third":false}`})
			break
		}
	}
	db, root, advance := autoStream(t, rows)
	q := autoQuery()
	q.Vocabulary.Limit = 2
	before, err := q.InspectDiscovery(t.Context(), root.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	s := before.Screen
	g := s.Guidance
	if s.ShortlistCost != 2 || g == nil || g.Field != "alert" || g.TriggerHits != 4 || g.TriggerMisses != 1 ||
		g.ControlHits != 0 || g.ControlMisses != 7 || g.Prioritized != 1 || len(s.Requests) != 2 ||
		s.Requests[0].Domain.Key != rows[15].key || s.Requests[1].Domain.Key != rows[0].key {
		t.Fatal(g, s)
	}
	after := advance([]autoRow{{rows[15].key, "alert", `{"top":false,"second":false,"third":false}`}})
	review, err := q.ReviewOutcomeChecks(t.Context(), root.Snapshot(), after)
	if err != nil || review.Results[0].Status != semantic.OutcomeMiss || review.Results[1].Status != semantic.OutcomePending ||
		review.Next.Screen.Guidance != nil {
		t.Fatal(review, err)
	}
	if c := review.GuidanceContrast; c == nil || c.Status != belief.ContrastPositive || c.TriggerHits != 4 || c.TriggerMisses != 2 || c.ControlMisses != 7 || c.Unpaired != 3 {
		t.Fatal(c)
	}
	if review.Results[0].GuidanceVerdict != belief.Contradicts || review.Results[1].GuidanceVerdict != belief.Outside {
		t.Fatal(review.Results)
	}
	// Exchange the original trigger and a fallback while both outcomes
	// resolve false. Replaying only the old request order would invert them.
	swapped := advance([]autoRow{
		{rows[15].key, "normal", `{"third":false}`},
		{rows[0].key, "alert", `{"third":false}`},
	})
	review, err = q.ReviewOutcomeChecks(t.Context(), root.Snapshot(), swapped)
	if err != nil || review.Results[0].Status != semantic.OutcomeMiss || review.Results[1].Status != semantic.OutcomeMiss ||
		review.Results[0].GuidanceVerdict != belief.Outside || review.Results[1].GuidanceVerdict != belief.Contradicts {
		t.Fatal(review.Results, err)
	}
	missing := advance([]autoRow{
		{rows[15].key, string([]byte{0xff}), `{"third":false}`},
		{rows[0].key, "alert", `{"third":true}`},
	})
	review, err = q.ReviewOutcomeChecks(t.Context(), root.Snapshot(), missing)
	if err != nil || review.Results[0].Status != semantic.OutcomeMiss || review.Results[0].GuidanceVerdict != belief.Unknown ||
		review.Results[1].GuidanceVerdict != belief.Supports {
		t.Fatal(review.Results, err)
	}
	if c := review.GuidanceContrast; c.Status != belief.ContrastPositive || c.TriggerHits != 5 || c.TriggerMisses != 1 || c.ControlMisses != 7 || c.Unpaired != 3 {
		t.Fatal(c)
	}
	// Unrequested changes overturn the contrast, while the trigger
	// still has enough hits. Domain-only edits transfer between cohorts.
	var edits []autoRow
	for _, row := range rows[:10] {
		edits = append(edits, autoRow{row.key, "normal", `{"third":true}`})
	}
	edits = append(edits, autoRow{rows[15].key, "alert", `{"third":false}`})
	reversed := advance(edits)
	review, err = q.ReviewOutcomeChecks(t.Context(), root.Snapshot(), reversed)
	if c := review.GuidanceContrast; err != nil || c == nil || c.Status != belief.ContrastReversed || c.TriggerHits != 4 || c.TriggerMisses != 2 || c.ControlHits != 10 || c.Unpaired != 0 {
		t.Fatal(c, err)
	}
	transfer := advance([]autoRow{{rows[10].key, "normal", rows[10].doc}, {rows[11].key, "normal", rows[11].doc}})
	review, err = q.ReviewOutcomeChecks(t.Context(), root.Snapshot(), transfer)
	if c := review.GuidanceContrast; err != nil || c == nil || c.Status != belief.ContrastInsufficient || c.TriggerHits != 2 || c.ControlHits != 12 {
		t.Fatal(c, err)
	}
	review, err = q.ReviewOutcomeChecks(t.Context(), root.Snapshot(), root.Snapshot())
	if err != nil || review.Results[0].GuidanceVerdict != belief.Unknown || review.Results[1].GuidanceVerdict != belief.Outside {
		t.Fatal(review.Results, err)
	}
	// Three unrequested cases become contradictions. One requested case
	// enters and a former contradiction loses its outcome. Both sources
	// change on some keys. A holdout must never count as a fifth entry.
	batch := slices.Clone(rows)
	for _, i := range []int{3, 4, 5, 15, 16} {
		batch[i].text = "alert"
		batch[i].doc = `{"third":false}`
	}
	batch[14].doc = `{}`
	changed := advance(batch)
	review, err = q.ReviewOutcomeChecks(t.Context(), root.Snapshot(), changed)
	d := review.GuidanceChanges
	if err != nil || d == nil || d.EnteredRequested != 1 || d.EnteredUnrequested != 3 || d.Exited != 1 || len(d.Examples) != 2 ||
		review.GuidanceContrast.TriggerMisses != 4 || d.EnteredFrom != (semantic.GuidanceStates{Outside: 3, Unknown: 1}) || d.ExitedTo != (semantic.GuidanceStates{Unknown: 1}) {
		t.Fatal(d, err)
	}
	if d.RecheckCount != 1 || len(d.Rechecks) != 1 || d.Rechecks[0].Missing != (belief.GapField{Source: q.Target, Field: "/third"}) ||
		d.Rechecks[0].Availability != belief.GapFieldUnavailable || d.Rechecks[0].After.Target.Key != rows[14].key {
		t.Fatal(d)
	}
	var examples []semantic.GuidanceExample
	var tasks []semantic.GuidanceGap
	stream, err := q.ObserveOutcomeChecks(t.Context(), root.Snapshot(), changed, semantic.GuidanceObserver{
		Unrequested: func(x semantic.GuidanceExample) error { examples = append(examples, x); x.Prior = ""; return nil },
		Recheck:     func(x semantic.GuidanceGap) error { tasks = append(tasks, x); return nil },
	})
	if err != nil || !reflect.DeepEqual(stream, review) || len(examples) != 3 || !slices.Equal(tasks, d.Rechecks) {
		t.Fatal(stream, err)
	}
	stop := errors.New("stop observing")
	for _, obs := range []semantic.GuidanceObserver{
		{Unrequested: func(semantic.GuidanceExample) error { return stop }},
		{Recheck: func(semantic.GuidanceGap) error { return stop }},
	} {
		aborted, err := q.ObserveOutcomeChecks(t.Context(), root.Snapshot(), changed, obs)
		if !errors.Is(err, stop) || !reflect.DeepEqual(aborted, semantic.OutcomeReview{}) {
			t.Fatal(aborted, err)
		}
	}
	follow := func(current *evidence.Snapshot) (semantic.GuidanceFollowup, semantic.GuidanceResolution) {
		t.Helper()
		var got semantic.GuidanceResolution
		count := 0
		summary, err := q.FollowGuidanceRechecks(t.Context(), root.Snapshot(), changed, current, func(r semantic.GuidanceResolution) error { got = r; count++; return nil })
		if err != nil || count != 1 || got.Request != tasks[0] {
			t.Fatal(summary, got, err)
		}
		return summary, got
	}
	if summary, row := follow(changed); summary.Pending != 1 || row.Pending == nil || *row.Pending != tasks[0] {
		t.Fatal(summary, row)
	}
	if summary, row := follow(root.Snapshot()); summary.Confirmed != 1 || row.Verdict != belief.Contradicts || row.Pending != nil {
		t.Fatal(summary, row)
	}
	aborted, err := q.FollowGuidanceRechecks(t.Context(), root.Snapshot(), changed, changed, func(semantic.GuidanceResolution) error { return stop })
	if !errors.Is(err, stop) || aborted != (semantic.GuidanceFollowup{}) {
		t.Fatal(aborted, err)
	}
	// If both inputs are unavailable the trigger must be checked first.
	batch[14].text = string([]byte{0xff})
	both := advance(batch)
	if summary, row := follow(both); summary.Pending != 1 || row.Pending.Missing.Source != q.Domain {
		t.Fatal(summary, row)
	}
	review, err = q.ReviewOutcomeChecks(t.Context(), root.Snapshot(), both)
	if err != nil || review.GuidanceChanges.RecheckCount != 1 || review.GuidanceChanges.Rechecks[0].Missing.Source != q.Domain ||
		review.GuidanceChanges.Rechecks[0].Availability != belief.GapFieldUnavailable {
		t.Fatal(review, err)
	}
	for _, source := range []string{q.Domain, q.Target} {
		var sources []evidence.Source
		for _, cut := range root.Snapshot().Cuts() {
			if cut.Name == source {
				cut.Refs = slices.DeleteFunc(cut.Refs, func(ref evidence.Ref) bool { return ref.Key == rows[14].key })
			}
			sources = append(sources, evidence.Source{Cut: cut})
		}
		removed, err := root.Snapshot().Advance(t.Context(), db, sources...)
		if err != nil {
			t.Fatal(err)
		}
		// Independent archives can reuse a sequence with a different
		// payload. Both adjacent pairs agree because the pin was absent.
		replayed := slices.Clone(rows)
		if source == q.Domain {
			replayed[14].text = "normal"
		} else {
			replayed[14].doc = `{"third":true}`
		}
		_, conflict, _ := autoStream(t, replayed)
		last := conflict.Snapshot()
		if err := removed.CheckCompatible(last); err != nil {
			t.Fatal(err)
		}
		if _, err := root.Snapshot().Diff(last); !errors.Is(err, evidence.ErrEvidence) {
			t.Fatal(err)
		}
		result, err := q.FollowGuidanceRechecks(t.Context(), root.Snapshot(), removed, last, func(semantic.GuidanceResolution) error {
			t.Fatal("visitor called before checking immutable pins")
			return nil
		})
		if !errors.Is(err, evidence.ErrEvidence) || result != (semantic.GuidanceFollowup{}) {
			t.Fatal(result, err)
		}
		check, err := q.ReviewOutcomeChecks(t.Context(), root.Snapshot(), removed)
		if err != nil {
			t.Fatal(err)
		}
		summary, row := follow(removed)
		if source == q.Domain && (summary.Retired != 1 || row.Pending != nil) || source == q.Target && (summary.Pending != 1 || row.Pending.Availability != belief.GapRecordAbsent) {
			t.Fatal(summary, row)
		}
		lost := check.GuidanceChanges
		if source == q.Domain {
			if lost.ExitedTo.Absent != 1 || lost.RecheckCount != 0 {
				t.Fatal(lost)
			}
		} else if lost.RecheckCount != 1 || lost.Rechecks[0].Availability != belief.GapRecordAbsent || lost.Rechecks[0].Missing.Source != q.Target {
			t.Fatal(lost)
		}
	}
	for i, x := range d.Examples {
		if x.Prior != belief.Outside || x.Before.Domain.Key != rows[3+i].key || x.After.Domain.Key != x.Before.Domain.Key || x.After.Target.Key != x.After.Domain.Key {
			t.Fatal(x)
		}
		if _, err := root.Snapshot().Resolve(x.Before.Target); err != nil {
			t.Fatal(err)
		}
		if _, err := changed.Resolve(x.After.Target); err != nil {
			t.Fatal(err)
		}
	}

	for _, test := range []struct {
		text, doc string
		want      belief.Verdict
	}{
		{"alert", `{"third":true}`, belief.Supports}, {"normal", `{}`, belief.Outside},
	} {
		summary, row := follow(advance([]autoRow{{rows[14].key, test.text, test.doc}}))
		if row.Verdict != test.want || row.Pending != nil || summary.Supports+summary.Outside != 1 {
			t.Fatal(summary, row)
		}
	}
	// A reversal from explicit support and a newly added domain key
	// must not be confused with resolving a missing value.
	batch = slices.Clone(rows)
	batch[10].doc = `{"third":false}`
	batch[14].doc = `{"third":true}`
	for i := 10000; ; i++ {
		key := fmt.Sprint(i)
		if !belief.ValidationKey(key) {
			batch = append(batch, autoRow{key, "alert", `{"third":false}`})
			break
		}
	}
	review, err = q.ReviewOutcomeChecks(t.Context(), root.Snapshot(), advance(batch))
	d = review.GuidanceChanges
	if err != nil || d.EnteredFrom != (semantic.GuidanceStates{Supports: 1, Absent: 1}) ||
		d.RecheckCount != 0 || d.ExitedTo != (semantic.GuidanceStates{Supports: 1}) || len(d.Examples) != 2 || d.Examples[0].Prior != belief.Supports ||
		d.Examples[1].Prior != "" || d.Examples[1].Before != (semantic.OutcomeCheck{}) {
		t.Fatal(d, err)
	}
	batch[14].text = "normal"
	batch[14].doc = `{}`
	review, err = q.ReviewOutcomeChecks(t.Context(), root.Snapshot(), advance(batch))
	if err != nil || review.GuidanceChanges.RecheckCount != 0 || review.GuidanceChanges.ExitedTo != (semantic.GuidanceStates{Outside: 1}) {
		t.Fatal(review.GuidanceChanges, err)
	}

}

func TestEligibleOutcomeCutoff(t *testing.T) {
	// A and B tie on observed hits. With one slot, B needs one more hit.
	// C, when present, fails the initial screen and would cost three.
	for _, rare := range []bool{false, true} {
		var rows []autoRow
		for i := 0; len(rows) < 10; i++ {
			key := fmt.Sprint(i)
			if belief.ValidationKey(key) {
				continue
			}
			n := len(rows)
			doc := map[string]bool{"a": n < 4}
			if n < 7 {
				doc["b"] = n < 4
			}
			if rare && n < 6 {
				doc["c"] = n < 2
			}
			raw, err := json.Marshal(doc)
			if err != nil {
				t.Fatal(err)
			}
			rows = append(rows, autoRow{key, "note", string(raw)})
		}
		_, root, advance := autoStream(t, rows)
		q := autoQuery()
		q.Vocabulary.Limit = 1
		q.Samples = 1
		report, err := q.InspectDiscovery(t.Context(), root.Snapshot())
		if err != nil {
			t.Fatal(err)
		}
		s := report.Screen
		if s.Eligible != 2 || s.ShortlistCost != 1 || s.ShortlistMinHits != 1 || len(s.Requests) != 1 || s.Closest.Feature.Path != "/b" ||
			s.Closest.MinAdditional != 0 || s.Closest.Misses != 3 || s.Closest.Unknown != 3 {
			t.Fatal(s, s.Closest)
		}
		next := advance([]autoRow{{s.Requests[0].Domain.Key, "note", `{"a":false,"b":true}`}})
		review, err := q.ReviewOutcomeChecks(t.Context(), root.Snapshot(), next)
		if err != nil || review.Progress.Field != "/b" || review.Results[0].Status != semantic.OutcomeHit || review.Progress.Selected || review.RequestedOnly.ShortlistCost != 0 || review.WithoutResolved.ShortlistCost != 1 || review.Progress.HitFloor != 5 {
			t.Fatal(review, err)
		}
		checkMasked := func(review semantic.OutcomeReview, doc string) {
			t.Helper()
			// Keep A and every other case at their current values.
			masked := advance([]autoRow{{s.Requests[0].Domain.Key, "note", doc}})
			actual, err := q.ReviewOutcomeChecks(t.Context(), root.Snapshot(), masked)
			x, y := review.WithoutResolved, actual.Reassessed
			if err != nil || y == nil || x.Hits != y.Hits || x.Misses != y.Misses || x.Unknown != y.Unknown ||
				(x.ShortlistCost == 0) != (actual.Progress.Field != "") {
				t.Fatal(x, y, err)
			}
		}
		checkMasked(review, `{"a":false}`)
		// A miss cannot meet the old tie break, but losing an unrelated
		// leader hit lets B enter the actual vocabulary anyway.
		lower := advance([]autoRow{
			{s.Requests[0].Domain.Key, "note", `{"a":false,"b":false}`},
			{rows[0].key, "note", `{"a":false,"b":true}`},
		})
		review, err = q.ReviewOutcomeChecks(t.Context(), root.Snapshot(), lower)
		if err != nil || review.Progress.Field != "/b" || review.RequestedOnly.ShortlistCost != 1 ||
			review.RequestedOnly.Misses != 4 || review.RequestedOnly.Unknown != 2 || review.WithoutResolved.ShortlistCost != 0 || review.Progress.HitFloor != 4 {
			t.Fatal(review, err)
		}
		checkMasked(review, `{"a":false}`)
		// Conversely the request clears the original cutoff but another
		// field gains a hit on that very row and keeps its lead.
		higher := advance([]autoRow{
			{s.Requests[0].Domain.Key, "note", `{"a":true,"b":true}`},
			{rows[0].key, "note", rows[0].doc},
		})
		review, err = q.ReviewOutcomeChecks(t.Context(), root.Snapshot(), higher)
		if err != nil || review.Progress.Field != "" || review.RequestedOnly.ShortlistCost != 0 || review.WithoutResolved.ShortlistCost != 2 || review.Progress.HitFloor != 6 {
			t.Fatal(review, err)
		}
		checkMasked(review, `{"a":true}`)
	}
}

func TestOutcomeCutoff(t *testing.T) {
	q := autoQuery()
	q.Vocabulary.Limit = 2
	for _, tc := range []struct {
		field    string
		cost     uint64
		requests int
	}{
		{"a", 3, 2}, // five hits tie /middle and win by name
		{"z", 4, 2}, // six needed to displace /middle
		{"", 4, 0},  // only one unknown for /rare
	} {
		var rows []autoRow
		for i := 0; len(rows) < 12; i++ {
			key := fmt.Sprint(i)
			if belief.ValidationKey(key) {
				continue
			}
			n := len(rows)
			doc := map[string]bool{"hot": n < 6, "middle": n < 5}
			if n < 11 {
				doc["rare"] = n < 2
			}
			if tc.field != "" && n < 5 {
				doc[tc.field] = n < 2
			}
			raw, err := json.Marshal(doc)
			if err != nil {
				t.Fatal(err)
			}
			rows = append(rows, autoRow{key, "note", string(raw)})
		}
		_, root, _ := autoFixture(t, rows, len(rows))
		report, err := q.InspectDiscovery(t.Context(), root.Snapshot())
		field := tc.field
		if field == "" {
			field = "rare"
		}
		if err != nil || report.Screen.ShortlistCost != tc.cost || len(report.Screen.Requests) != tc.requests ||
			report.Screen.Closest.Feature.Path != "/"+field || report.Screen.Closest.MinAdditional != 1 {
			t.Fatal(tc, report.Screen, err)
		}
	}
}

func TestOutcomeProgress(t *testing.T) {
	var rows []autoRow
	for i := 0; len(rows) < 12; i++ {
		key := fmt.Sprint(i)
		if belief.ValidationKey(key) {
			continue
		}
		n := len(rows)
		text := "normal"
		if n < 6 {
			text = "alert"
		}
		rows = append(rows, autoRow{key, text, fmt.Sprintf(`{"hot":%t,"wet":%t}`, n < 6, n < 2)})
	}
	_, root, advance := autoStream(t, rows)
	next := advance([]autoRow{{rows[2].key, "alert", `{"hot":true,"wet":true}`}})
	q := autoQuery()
	q.Samples = 0
	r, err := q.ReviewOutcomeChecks(t.Context(), root.Snapshot(), next)
	want := semantic.OutcomeProgress{Feature: semantic.Feature{Boolean: true, Path: "/wet"}, Field: "/wet", HitFloor: 3, Positive: 1, Trials: 1, Opposed: 3, Selected: true}
	if err != nil || r.Progress == nil || *r.Progress != want || r.Reassessed.MinAdditional != 0 {
		t.Fatal(r.Progress, err)
	}
	q.Vocabulary.Limit = 1
	r, err = q.ReviewOutcomeChecks(t.Context(), root.Snapshot(), next)
	if err != nil || r.Progress == nil || *r.Progress != (semantic.OutcomeProgress{Feature: want.Feature, HitFloor: 7}) || r.Reassessed.MinAdditional != 0 {
		t.Fatal(r.Progress, err)
	}
}

func TestOutcomeScreen(t *testing.T) {
	var rows []autoRow
	for i := 0; len(rows) < 7; i++ {
		key := fmt.Sprint(i)
		if belief.ValidationKey(key) {
			continue
		}
		n := len(rows)
		doc := map[string]any{"rare": n == 0, "eligible": n < 4}
		if n < 3 {
			doc["always"] = true
		}
		if n < 5 {
			doc["b"], doc["a"] = n < 4, n < 4
		}
		data, err := json.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		rows = append(rows, autoRow{key, "note", string(data)})
	}
	for i := 100; ; i++ {
		if key := fmt.Sprint(i); belief.ValidationKey(key) {
			rows = append(rows, autoRow{key, "note", `{"a":false,"always":false,"extra":true}`})
			break
		}
	}
	db, root, update := autoStream(t, rows)
	q := autoQuery()
	report, err := q.InspectDiscovery(t.Context(), root.Snapshot())
	views := root.Snapshot().Sources()
	key := min(rows[5].key, rows[6].key)
	domain, _ := views[q.Domain].Lookup(key)
	target, _ := views[q.Target].Lookup(key)
	want := semantic.OutcomeScreen{ShortlistCost: 1, Requests: []semantic.OutcomeCheck{{Domain: domain, Target: target}}, DiscoveryCases: 7, Considered: 5, FewHits: 1, NoMiss: 1, TooSparse: 2, Eligible: 1,
		Closest: &semantic.OutcomeGap{Feature: semantic.Feature{Boolean: true, Path: "/a"}, Hits: 4, Misses: 1, Unknown: 2, MinAdditional: 1}}
	if err != nil || report.Outcomes != 1 || !reflect.DeepEqual(report.Screen, &want) {
		t.Fatal(report.Screen, err)
	}
	// Dropping the target leaves the same gap, but removes its pin.
	var sources []evidence.Source
	for _, c := range root.Snapshot().Cuts() {
		if c.Name == q.Target {
			c.Complete = false
			c.Refs = slices.DeleteFunc(c.Refs, func(ref evidence.Ref) bool { return ref.Key == key })
		}
		sources = append(sources, evidence.Source{Cut: c})
	}
	partial, err := root.Snapshot().Advance(t.Context(), db, sources...)
	if err != nil {
		t.Fatal(err)
	}
	report, err = q.InspectDiscovery(t.Context(), partial)
	want.Requests[0].Target = evidence.Ref{}
	if err != nil || !reflect.DeepEqual(report.Screen, &want) {
		t.Fatal(report.Screen, err)
	}
	noSamples := q
	noSamples.Samples = 0
	report, err = noSamples.InspectDiscovery(t.Context(), partial)
	want.Requests = nil
	if err != nil || !reflect.DeepEqual(report.Screen, &want) {
		t.Fatal(report.Screen, err)
	}
	// The old candidate becomes eligible and its sibling is selected.
	// Evaluate the original predicate, even when the new one is absent.
	for _, test := range []struct {
		doc    string
		status semantic.OutcomeStatus
	}{
		{`{"a":true}`, semantic.OutcomeHit}, {`{"a":false}`, semantic.OutcomeMiss}, {`{"a":null}`, semantic.OutcomePending},
	} {
		next := update([]autoRow{{key, "note", test.doc}})
		review, err := q.ReviewOutcomeChecks(t.Context(), partial, next)
		if err != nil || len(review.Results) != 1 || review.Results[0].Status != test.status ||
			review.Results[0].Request.Target.Seq != 0 || review.Results[0].Current.Target.Seq == 0 ||
			review.Previous.Screen.Closest.Feature.Path != "/a" {
			t.Fatal(review, err)
		}
		if a := review.Reassessed; a == nil || a.Feature.Path != "/a" || (a.MinAdditional == 0) != (test.status != semantic.OutcomePending) {
			t.Fatal(a)
		}
		if test.status != semantic.OutcomePending && review.Next.Screen.Closest.Feature.Path != "/b" {
			t.Fatal(review.Next.Screen)
		}
	}
	for i := range sources {
		if sources[i].Cut.Name == q.Domain {
			sources[i].Cut.Complete = false
			sources[i].Cut.Refs = slices.DeleteFunc(sources[i].Cut.Refs, func(ref evidence.Ref) bool { return ref.Key == key })
		}
	}
	gone, err := partial.Advance(t.Context(), db, sources...)
	if err != nil {
		t.Fatal(err)
	}
	review, err := q.ReviewOutcomeChecks(t.Context(), partial, gone)
	if err != nil || len(review.Results) != 1 || review.Results[0].Status != semantic.OutcomeGone || review.RequestedOnly.Unknown != 2 || review.RequestedOnly.ShortlistCost != 1 || review.WithoutResolved.Unknown != 1 {
		t.Fatal(review, err)
	}
	review, err = noSamples.ReviewOutcomeChecks(t.Context(), partial, gone)
	if err != nil || len(review.Results) != 0 || review.Reassessed.Unknown != 1 || review.Reassessed.MinAdditional != 1 {
		t.Fatal(review, err)
	}
	// Retract a known domain case while keeping its target. Change the
	// holdout in the same transition; it must never enter the counts.
	edited := update([]autoRow{{rows[7].key, "other", `{"a":true}`}})
	sources = nil
	for _, c := range edited.Cuts() {
		if c.Name == q.Domain {
			c.Complete = false
			c.Refs = slices.DeleteFunc(c.Refs, func(ref evidence.Ref) bool { return ref.Key == rows[0].key })
		}
		sources = append(sources, evidence.Source{Cut: c})
	}
	retracted, err := edited.Advance(t.Context(), db, sources...)
	if err != nil {
		t.Fatal(err)
	}
	review, err = q.ReviewOutcomeChecks(t.Context(), root.Snapshot(), retracted)
	if err != nil || review.Reassessed.Hits != 3 || review.Reassessed.Misses != 1 || review.Reassessed.MinAdditional != 2 {
		t.Fatal(review.Reassessed, err)
	}
	// At equal cost prefer resolving an unknown over collecting a new
	// case, even when the fully observed predicate has more support.
	for i := range rows[:7] {
		rows[i].doc = `{"full":true,"partial":true}`
	}
	rows[0].doc = `{"full":true}`
	_, altered, _ := autoFixture(t, rows, len(rows))
	report, err = q.InspectDiscovery(t.Context(), altered.Snapshot())
	if err != nil || report.Screen.Closest.Feature.Path != "/partial" || report.Screen.Closest.MinNewCases != 0 || report.Screen.Closest.MinMisses != 1 {
		t.Fatal(report, err)
	}
	q.Policy.MinDiscovery = math.MaxInt
	report, err = q.InspectDiscovery(t.Context(), root.Snapshot())
	if err != nil || report.Screen.FewHits != 5 || report.Screen.Closest.MinAdditional != 2*uint64(math.MaxInt)-7 ||
		report.Screen.Closest.MinNewCases != 2*uint64(math.MaxInt)-7 || report.Screen.Closest.MinHits != math.MaxInt-4 {
		t.Fatal(report, err)
	}
}

func studyFeed(heads ...*branch.Branch) func(context.Context) (*branch.Branch, error) {
	return func(context.Context) (*branch.Branch, error) {
		if len(heads) == 0 {
			return nil, nil
		}
		h := heads[0]
		heads = heads[1:]
		return h, nil
	}
}

func checkInitialTasks(t *testing.T, db branch.Store, pair *semantic.Competition, replay semantic.ExperimentReplay, latest string, rounds int) {
	t.Helper()
	ctx := t.Context()
	counted := &manifestCounter{Store: db, id: replay.FromSnapshot}
	view, err := semantic.OpenInitialCounterexamples(ctx, counted, pair.InitialID)
	if err != nil {
		t.Fatal(err)
	}
	expected, err := pair.Review.Predictions()
	if err != nil {
		t.Fatal(err)
	}
	if got, err := view.Predictions(); err != nil || got != expected {
		t.Fatal(got, err)
	}
	left, right := pair.Review.Target, pair.Review.Source
	var cursor semantic.StudyCounterexampleCursor
	var pending []semantic.StudyCaseRef
	var opposed, joint int
	var previous string
	for {
		page, err := view.Page(ctx, cursor, 2)
		if err != nil || page.Revisions != expected.Revisions {
			t.Fatal(page, err)
		}
		for _, row := range page.Cases {
			x, _ := left.VerdictAt(row.Key)
			y, _ := right.VerdictAt(row.Key)
			if row.Key <= previous || belief.ValidationKey(row.Key) || row.Verdicts != (belief.VerdictPair{Left: x, Right: y}) || x != belief.Contradicts && y != belief.Contradicts {
				t.Fatal(row)
			}
			previous = row.Key
			if row.Verdicts.Opposed() {
				opposed++
			}
			if x == belief.Contradicts && y == belief.Contradicts {
				joint++
			}
			if x == belief.Contradicts {
				pending = append(pending, semantic.StudyCaseRef{Hypothesis: page.TargetHypothesis, Key: row.Key})
			}
			if y == belief.Contradicts {
				pending = append(pending, semantic.StudyCaseRef{Hypothesis: page.SourceHypothesis, Key: row.Key})
			}
		}
		cursor = page.Next
		if cursor == (semantic.StudyCounterexampleCursor{}) {
			break
		}
		if cursor.StudyID != pair.InitialID {
			t.Fatal(cursor)
		}
	}
	if len(pending) != left.Verification().Discovery.Contradicts+right.Verification().Discovery.Contradicts || opposed != pair.Disagreements {
		t.Fatal(len(pending), opposed)
	}
	status, err := view.Reconcile(ctx, pending)
	if err != nil || len(status) != len(pending) {
		t.Fatal(err)
	}
	for i, item := range status {
		if item.StudyCaseRef != pending[i] || item.State != semantic.StudyCasePresent || item.Verdict != belief.Contradicts {
			t.Fatal(item)
		}
	}
	plan, err := view.PlanDiscoveryRefresh(ctx, 8)
	if err != nil || counted.reads != 1 {
		t.Fatal(counted.reads, err)
	}
	actual, err := replay.ReviewRefresh(ctx, semantic.RefreshSelection{Budget: 8, DiscoveryOnly: true})
	if err != nil || len(plan) != len(actual) {
		t.Fatal(len(plan), len(actual), err)
	}
	for i, item := range plan {
		if belief.ValidationKey(item.Request.Key) || !reflect.DeepEqual(item.Request, actual[i].Request) || item.Availability != actual[i].PreviousAvailability {
			t.Fatal(item)
		}
	}
	// A collector can review just its page. Concatenation must be
	// identical to full-plan replay, including unknown and skipped fields.
	all, err := replay.ReviewRefresh(ctx, semantic.RefreshSelection{Budget: math.MaxInt, DiscoveryOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	var after semantic.StudyRefreshCursor
	offset, pages := 0, 0
	for {
		page, err := replay.ReviewRefreshPage(ctx, view, after, 2)
		if err != nil || page.From != expected.Revisions || page.To.Snapshot != replay.ToSnapshot || page.Total != len(all) || len(page.Reviews) != min(2, len(all)-offset) {
			t.Fatal(page, err)
		}
		end := offset + len(page.Reviews)
		if !reflect.DeepEqual(page.Reviews, all[offset:end]) {
			t.Fatal("different page outcomes")
		}
		pages++
		offset = end
		if page.Next == (semantic.StudyRefreshCursor{}) {
			break
		}
		if page.Next.Offset != end || end >= len(all) {
			t.Fatal(page.Next)
		}
		after = page.Next
	}
	if offset != len(all) || counted.reads != 1 {
		t.Fatal(offset, counted.reads)
	}
	t.Logf("review page requests=%d pages=%d", offset, pages)
	// Cold start using only the latest study ID. The original selection
	// record is unavailable and the first round may have switched pairs.
	cold := &manifestCounter{Store: missingStudyChild{Store: db, id: pair.InitialID}, id: replay.FromSnapshot}
	base, history, err := semantic.OpenStudyDiscovery(ctx, cold, latest, rounds, 8)
	if err != nil || len(history) != rounds || history[0].From != expected.Revisions || history[rounds-1].ID != latest {
		t.Fatal("baseline", err)
	}
	if defs, err := base.Predictions(); err != nil || defs != expected {
		t.Fatal(defs, err)
	}
	if got, err := base.Reconcile(ctx, pending); err != nil || !reflect.DeepEqual(got, status) {
		t.Fatal("baseline statuses", err)
	}
	if got, err := base.PlanDiscoveryRefresh(ctx, 8); err != nil || !reflect.DeepEqual(got, plan) || !reflect.DeepEqual(history[0].Refresh, actual) {
		t.Fatal("baseline refresh", err)
	}
	// Switch origins independently verify the prior cut and its examples.
	wantReads := 1
	if history[0].Decision.FollowChallenge {
		wantReads++
	}
	if cold.reads != wantReads {
		t.Fatal("unexpected baseline reads", cold.reads, wantReads)
	}
	for _, round := range history {
		if !round.Decision.FollowChallenge {
			if round.Switch != nil {
				t.Fatal("spurious switch")
			}
			continue
		}
		selected, err := semantic.OpenStudyCounterexamples(ctx, db, round.ID)
		if err != nil || round.Switch == nil {
			t.Fatal("missing selection", err)
		}
		got := round.Switch
		if defs, err := selected.Predictions(); err != nil || defs != got.Predictions || defs.Revisions != round.Decision.Revisions {
			t.Fatal(defs, err)
		}
		if page, err := selected.Page(ctx, semantic.StudyCounterexampleCursor{}, 8); err != nil || !reflect.DeepEqual(page, got.Counterexamples) {
			t.Fatal(page, err)
		}
		queue, err := selected.OpenRefreshQueue(ctx)
		if err != nil {
			t.Fatal(err)
		}
		first, err := queue.Page(ctx, semantic.StudyRefreshCursor{}, 8)
		if err != nil || got.RefreshTotal != first.Total || got.RefreshNext != first.Next || !reflect.DeepEqual(first.Requests, got.Refresh) {
			t.Fatal(first, err)
		}
		if first.Total > 1 {
			// Force a boundary inside the real plan and resume from the
			// switch itself, without reading the first record twice.
			one, err := semantic.StudyDiscoveryHistory(ctx, db, round.ID, round.ParentID, 1, 1)
			if err != nil || len(one) != 1 || one[0].Switch == nil {
				t.Fatal(err)
			}
			sw := one[0].Switch
			if sw.RefreshTotal != first.Total || sw.RefreshNext.Offset != 1 || !reflect.DeepEqual(sw.Refresh, first.Requests[:1]) {
				t.Fatal(sw)
			}
			tail, err := selected.RefreshPage(ctx, sw.RefreshNext, math.MaxInt)
			if err != nil || tail.Next != (semantic.StudyRefreshCursor{}) || len(tail.Requests) != first.Total-1 {
				t.Fatal(tail, err)
			}
			all, err := queue.Page(ctx, semantic.StudyRefreshCursor{}, math.MaxInt)
			if err != nil || !reflect.DeepEqual(all.Requests[1:], tail.Requests) {
				t.Fatal("lost refresh tasks", err)
			}
			t.Logf("switch resumed requests=%d", len(tail.Requests))
		}
		if cursor := got.Counterexamples.Next; cursor != (semantic.StudyCounterexampleCursor{}) {
			next, err := selected.Page(ctx, cursor, 8)
			if err != nil || len(next.Cases) == 0 || next.Cases[0].Key <= cursor.After {
				t.Fatal(next, err)
			}
		}
		t.Logf("switch cases=%d requests=%d", len(got.Counterexamples.Cases), len(got.Refresh))
	}
	if rounds > 1 {
		if v, rows, err := semantic.OpenStudyDiscovery(ctx, db, latest, rounds-1, 8); !errors.Is(err, semantic.ErrReplayLimit) || v != nil || rows != nil {
			t.Fatal("partial history", err)
		}
	}
	broken := missingStudyChild{Store: db, id: history[rounds-1].ReplayID}
	if v, rows, err := semantic.OpenStudyDiscovery(ctx, broken, latest, rounds, 8); !errors.Is(err, evidence.ErrEvidence) || v != nil || rows != nil {
		t.Fatal("incomplete history", err)
	}
	t.Logf("initial tasks=%d joint=%d refresh=%d", len(pending), joint, len(plan))
}

func TestAwaitCompetition(t *testing.T) {
	ctx := t.Context()
	var rows []autoRow
	for i := 0; len(rows) < 12; i++ {
		key := fmt.Sprint(i)
		if belief.ValidationKey(key) {
			continue
		}
		if len(rows) < 6 {
			rows = append(rows, autoRow{key, "alert", `{"a":true,"b":true}`})
		} else {
			rows = append(rows, autoRow{key, "other", `{"a":false,"b":false}`})
		}
	}
	db, root, advance := autoStream(t, rows)
	q := autoQuery()
	q.Schema = semantic.ContextSchema{"notes": {"alarm": {Pattern: "alert"}}, "facts": {"a": {Path: "/a", Boolean: true}, "b": {Path: "/b", Boolean: true}}}
	head := func(name string, changes ...autoRow) *branch.Branch {
		h, err := branch.Create(ctx, db, name, "reader", dependency.Input{Snapshot: advance(changes)})
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	hold := 0
	for !belief.ValidationKey(fmt.Sprint(hold)) {
		hold++
	}
	validation := head("validation", autoRow{fmt.Sprint(hold), "alert", `{"a":true,"b":false}`})
	cursor := head("cursor")
	fresh, _ := strconv.Atoi(rows[len(rows)-1].key)
	fresh++
	for belief.ValidationKey(fmt.Sprint(fresh)) {
		fresh++
	}
	future := head("future", autoRow{fmt.Sprint(fresh), "alert", `{}`})
	ahead := targetAhead(t, db, q, cursor.Snapshot(), future.Snapshot())
	missing := head("missing", autoRow{rows[0].key, "alert", `{"a":true}`}, autoRow{rows[1].key, "alert", `{"a":false,"b":false}`})
	updated := head("ready", autoRow{rows[0].key, "alert", `{"a":true,"b":false}`})
	// The final trigger is the aligned target alone, with unchanged domain pins.
	ready := targetAhead(t, db, q, missing.Snapshot(), updated.Snapshot())
	stop := errors.New("producer stopped")
	fail := func(context.Context) (*branch.Branch, error) { return nil, stop }
	if pair, err := q.AwaitCompetition(ctx, db, root, "reader", "trial", "prediction", fail, nil); pair != nil || !errors.Is(err, stop) {
		t.Fatal(pair, err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	defer cancel()
	if pair, err := q.AwaitCompetition(cancelled, db, root, "reader", "trial", "prediction", func(context.Context) (*branch.Branch, error) { cancel(); return ready, nil }, nil); pair != nil || !errors.Is(err, context.Canceled) {
		t.Fatal(pair, err)
	}
	feed := []*branch.Branch{root, validation, cursor, ahead, cursor, missing, ready}
	// Select on a later cut, then reverse the evidence. Keep the same
	// producer, including duplicates across the discovery/study boundary.
	query := q
	query.ReuseExact = true
	var events []string
	hooks := semantic.ExplorationObserver{
		Waiting: func(r semantic.DiscoveryReport) error { events = append(events, r.Snapshot); return nil },
		Started: func(c semantic.Competition) error {
			events = append(events, c.Heads[0].Snapshot().ID())
			c.Review = semantic.ExperimentReview{}
			return nil
		},
		Advanced: func(p semantic.StudyProgress) error { events = append(events, p.ID); return nil },
	}
	first, progress, err := query.FollowExploration(ctx, db, root, "reader", "continuous", "prediction", studyFeed(validation, ready, ready, missing, missing), hooks)
	if err != nil || first == nil || progress.ID == "" || progress.Step.Replay.FromSnapshot != ready.Snapshot().ID() || progress.Step.Replay.ToSnapshot != missing.Snapshot().ID() || !slices.Equal(events, []string{root.Snapshot().ID(), ready.Snapshot().ID(), progress.ID}) {
		t.Fatal(events, err)
	}
	checkInitialTasks(t, db, first, progress.Step.Replay, progress.ID, 1)
	view, err := semantic.OpenInitialCounterexamples(ctx, db, first.InitialID)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := view.PlanDiscoveryRefresh(ctx, 8)
	if err != nil || len(plan) != 1 || len(plan[0].Cases) != 2 || plan[0].Request.Key != fmt.Sprint(fresh) {
		t.Fatal(plan, err)
	}
	page, err := view.Page(ctx, semantic.StudyCounterexampleCursor{}, 1)
	if err != nil || page.Next.StudyID != first.InitialID {
		t.Fatal(page, err)
	}
	base, _, err := semantic.OpenStudyDiscovery(ctx, db, progress.ID, 1, 8)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := base.Page(ctx, page.Next, 1); !errors.Is(err, belief.ErrInvalid) {
		t.Fatal("reused initial cursor", err)
	}
	firstPage, err := base.Page(ctx, semantic.StudyCounterexampleCursor{}, 1)
	if err != nil || firstPage.Next.StudyID == progress.ID || firstPage.Next.After != page.Next.After {
		t.Fatal(firstPage, err)
	}
	later, err := semantic.OpenStudyCounterexamples(ctx, db, progress.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := later.Page(ctx, page.Next, 1); !errors.Is(err, belief.ErrInvalid) {
		t.Fatal(err)
	}
	if _, err := semantic.OpenInitialCounterexamples(ctx, db, progress.ID); err == nil {
		t.Fatal("accepted study as initial")
	}
	resumed, err := query.FollowStudy(ctx, db, progress.ID, "reader", "continuous", "prediction", studyFeed(missing, ready), nil)
	if err != nil {
		t.Fatal(err)
	}
	reopened, _, err := semantic.OpenStudyDiscovery(ctx, db, resumed.ID, 2, 8)
	if err != nil {
		t.Fatal(err)
	}
	if second, err := reopened.Page(ctx, firstPage.Next, 1); err != nil || len(second.Cases) != 1 || second.Next != (semantic.StudyCounterexampleCursor{}) {
		t.Fatal(second, err)
	}
	_, replayed, err := query.FollowExploration(ctx, db, root, "reader", "continuous", "prediction", studyFeed(ready, missing, ready), semantic.ExplorationObserver{})
	if err != nil || replayed.ID != resumed.ID || replayed.ID == progress.ID {
		t.Fatal(replayed.ID, resumed.ID, err)
	}
	var initialID string
	interrupted, empty, err := query.FollowExploration(ctx, db, root, "reader", "continuous", "prediction", studyFeed(ready), semantic.ExplorationObserver{Started: func(pair semantic.Competition) error { initialID = pair.InitialID; return stop }})
	if !errors.Is(err, stop) || empty.ID != "" {
		t.Fatal(empty.ID, err)
	}
	if interrupted == nil || initialID == "" || interrupted.InitialID != initialID || first.InitialID != initialID {
		t.Fatal(initialID)
	}
	// Neither live heads nor caller-editable reports are inputs to recovery.
	interrupted.Review = semantic.ExperimentReview{}
	interrupted.Heads = [2]*branch.Branch{}
	recovered, err := query.FollowInitial(ctx, db, initialID, "reader", "continuous", "prediction", studyFeed(ready, ready, missing, ready), nil)
	if err != nil || recovered.ID != resumed.ID {
		t.Fatal(recovered.ID, resumed.ID, err)
	}
	checkResume(t, recovered.Step, resumed.Step)
	notRead := func(context.Context) (*branch.Branch, error) {
		t.Fatal("read feed before validating checkpoint")
		return nil, nil
	}
	refs, err := first.Review.Revisions()
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{initialID, refs.Snapshot, refs.Target, refs.Source} {
		incomplete := missingStudyChild{Store: db, id: id}
		if _, err := query.FollowInitial(ctx, incomplete, initialID, "reader", "continuous", "prediction", notRead, nil); !errors.Is(err, evidence.ErrEvidence) {
			t.Fatal("missing initial evidence", id, err)
		}
	}
	if _, err := query.FollowInitial(ctx, db, resumed.ID, "reader", "continuous", "prediction", notRead, nil); err == nil {
		t.Fatal("accepted a study ID as an initial comparison")
	}
	if _, err := query.FollowStudy(ctx, db, initialID, "reader", "continuous", "prediction", notRead, nil); err == nil {
		t.Fatal("accepted an initial comparison as a study")
	}
	if _, err := semantic.OpenReplayCheckpoint(ctx, db, initialID, 1); err == nil {
		t.Fatal("accepted a parentless replay")
	}
	var buffer branch.Branch
	next := func(ctx context.Context) (*branch.Branch, error) {
		if len(feed) == 0 {
			return fail(ctx)
		}
		buffer = *feed[0]
		feed = feed[1:]
		return &buffer, nil
	}
	var waits []semantic.DiscoveryReport
	waiting := func(report semantic.DiscoveryReport) error {
		waits = append(waits, report)
		delete(q.Schema["facts"], "b")
		return nil
	}
	pair, err := q.AwaitCompetition(ctx, db, root, "reader", "trial", "prediction", next, waiting)
	if err != nil || len(feed) != 0 || len(waits) != 2 || waits[0].Snapshot != root.Snapshot().ID() || waits[1].Snapshot != missing.Snapshot().ID() || waits[1].Missing != 2 || pair == nil || pair.Disagreements != 1 {
		t.Fatal(waits, pair, err)
	}
	for _, h := range pair.Heads {
		if h == nil || h.Snapshot().ID() != ready.Snapshot().ID() {
			t.Fatal(h)
		}
	}
}

func TestAutoExplore(t *testing.T) {
	ctx := t.Context()
	var rows []autoRow
	for i, n := 0, 0; n < 12; i++ {
		key := fmt.Sprint(i)
		if belief.ValidationKey(key) {
			continue
		}
		note := "normal"
		if n < 6 {
			note = "alert"
		}
		rows = append(rows, autoRow{key, note, fmt.Sprintf(`{"hot":%t,"wet":%t}`, n < 6, n > 0 && n < 6)})
		n++
	}
	for i := 100; ; i++ {
		key := fmt.Sprint(i)
		if belief.ValidationKey(key) {
			rows = append(rows, autoRow{key, "alert", `{"hot":false}`})
			break
		}
	}
	db, root, _ := autoFixture(t, rows, len(rows))
	q := autoQuery()
	inferred, err := q.Run(ctx, db, root, "reader", "inferred", "question")
	if err != nil {
		t.Fatal(err)
	}
	if inferred.Choices[0].With.Rule.Then.Field != "/hot" || inferred.Choices[1].With.Rule.Then.Field != "/wet" || inferred.Review.Target.Verification().Validation.Contradicts != 1 || inferred.Review.Source.Verification().Validation.Unknown != 1 {
		t.Fatal(inferred.Choices)
	}
	q.Schema = semantic.ContextSchema{"notes": {"alarm": {Pattern: "alert"}}, "facts": {"temp": {Path: "/hot", Boolean: true}, "rain": {Path: "/wet", Boolean: true}}}
	run := func() (semantic.Competition, error) { return q.Run(ctx, db, root, "reader", "test", "prediction") }
	start := func() (semantic.DiscoveryReport, *semantic.Competition, error) {
		return q.StartExploration(ctx, db, root, "reader", "start", "prediction")
	}
	q.MaxPairs = 1
	if report, err := q.InspectDiscovery(ctx, root.Snapshot()); !errors.Is(err, belief.ErrPairLimit) || report != (semantic.DiscoveryReport{}) {
		t.Fatal(report, err)
	}
	if _, err := run(); !errors.Is(err, belief.ErrPairLimit) {
		t.Fatal(err)
	}
	if report, pair, err := start(); !errors.Is(err, belief.ErrPairLimit) || pair != nil || report != (semantic.DiscoveryReport{}) {
		t.Fatal(report, pair, err)
	}
	q.MaxPairs = 2
	q.Schema["facts"]["rain"] = semantic.Feature{Path: "/hot", Boolean: true}
	if _, err := run(); !errors.Is(err, semantic.ErrNoCompetition) {
		t.Fatal(err)
	}
	report, err := q.InspectDiscovery(ctx, root.Snapshot())
	if err != nil || report != (semantic.DiscoveryReport{Snapshot: root.Snapshot().ID(), Triggers: 1, Outcomes: 2, Positive: 2, Trials: 1, Agreed: 6}) {
		t.Fatal(report, err)
	}
	if wait, pair, err := start(); err != nil || pair != nil || wait != report {
		t.Fatal(wait, pair, err)
	}
	q.Schema["facts"]["rain"] = semantic.Feature{Path: "/wet", Boolean: true}
	report, err = q.InspectDiscovery(ctx, root.Snapshot())
	if err != nil || report.Agreed != 5 || report.Opposed != 1 || report.Missing != 0 {
		t.Fatal(report, err)
	}
	if ready, pair, err := start(); err != nil || ready != report || pair == nil || pair.Heads[0] == nil || pair.Heads[1] == nil || pair.Disagreements != 1 {
		t.Fatal(ready, pair, err)
	}
	partial := slices.Clone(rows)
	partial[0].doc = `{"hot":true}`
	_, sparseRoot, _ := autoFixture(t, partial, len(partial))
	report, err = q.InspectDiscovery(ctx, sparseRoot.Snapshot())
	if err != nil || report.Agreed != 5 || report.Opposed != 0 || report.Missing != 1 {
		t.Fatal(report, err)
	}
	incremental := q
	incremental.Since = root.Snapshot()
	if _, err := incremental.InspectDiscovery(ctx, sparseRoot.Snapshot()); !errors.Is(err, belief.ErrInvalid) {
		t.Fatal(err)
	}
	out, err := run()
	if err != nil {
		t.Fatal(err)
	}
	if out.Disagreements != 1 {
		t.Fatal(out.Disagreements)
	}
	for i, b := range []*belief.Belief{out.Review.Target, out.Review.Source} {
		v := b.Verification()
		if v.Discovery.Supports+v.Discovery.Contradicts != 6 || v.Validation.Unknown+v.Validation.Contradicts != 1 {
			t.Fatal(v)
		}
		if (out.Choices[i].With.Rule.Then.Field == "rain") != (v.Validation.Unknown == 1) {
			t.Fatal(v)
		}
		if i == 0 && (v.Discovery.Contradicts != 0 || v.Validation.Contradicts != 1 || v.State != belief.Refuted || !b.Counterexamples(1)[0].Validation) {
			t.Fatal("holdout did not refute discovery", v)
		}
		if out.Heads[i].Parents()[0] != root.ID() {
			t.Fatal("wrong parent")
		}
	}
	if _, err := run(); err == nil {
		t.Fatal("overwrote branches")
	}
	base, err := branch.Open(ctx, db, root.Name())
	if err != nil || base.ID() != root.ID() || base.Claim("prediction") != nil {
		t.Fatal("baseline moved", err)
	}
	// On an earlier cut with corroborating holdout data, the same prediction
	// survives. The subsequent record must reverse it without rewriting history.
	last := rows[len(rows)-1]
	for i := 200; ; i++ {
		key := fmt.Sprint(i)
		if key != last.key && belief.ValidationKey(key) {
			rows[len(rows)-1] = autoRow{key, "alert", `{"hot":true,"wet":"false"}`}
			break
		}
	}
	rows = append(rows, last)
	archive, baseline, next := autoFixture(t, rows, len(rows)-1)
	earlier, err := q.Run(ctx, archive, baseline, "reader", "prior", "prediction")
	if err != nil {
		t.Fatal(err)
	}
	if earlier.Choices[0].With.Rule != out.Choices[0].With.Rule || earlier.Review.Source.Verification().Validation.Unknown != 1 {
		t.Fatal("validation affected selection or coerced a string")
	}
	holdHead, err := branch.Create(ctx, archive, "hold", "reader", dependency.Input{Snapshot: next()})
	if err != nil {
		t.Fatal(err)
	}
	holdStep, err := earlier.Review.ExploreNext(ctx, archive, holdHead, q, "reader", "holdout", "prediction")
	if err != nil || holdStep.Mode != semantic.RecheckedOnly || holdStep.Competition.Heads[0] != nil {
		t.Fatal(holdStep.Mode, err)
	}
	delta := holdStep.Replay
	if len(delta.Counterexamples) != 0 {
		t.Fatal("holdout leaked into discovery", delta.Counterexamples)
	}
	cursor, err := earlier.Review.Revisions()
	if err != nil {
		t.Fatal(err)
	}
	empty, err := delta.CounterexampleHistory(ctx, cursor, 1)
	if err != nil || len(empty) != 1 || len(empty[0].Updates) != 0 {
		t.Fatal(empty, err)
	}
	if delta.Target.Before != belief.Supported || delta.Target.After != belief.Refuted || len(delta.Target.Checked) != 1 || delta.Target.Checked[0] != last.key || earlier.Review.Target.Verification().State != belief.Supported {
		t.Fatal(delta.Target)
	}
	// Revisit the same cut after a holdout-only withdrawal. The two
	// distinct revisions must survive, with no discovery branches.
	holdID, err := holdStep.SaveStudyCheckpoint(ctx, archive)
	if err != nil {
		t.Fatal(err)
	}
	var states []belief.State
	holdProgress, err := q.FollowStudy(ctx, archive, holdID, "reader", "hold-stream", "prediction", studyFeed(holdHead, baseline, baseline, holdHead), func(p semantic.StudyProgress) error {
		if p.Step.Mode != semantic.RecheckedOnly || len(p.Step.Replay.Counterexamples) != 0 || p.Step.Competition.Heads != ([2]*branch.Branch{}) {
			t.Fatal(p.Step.Mode)
		}
		states = append(states, p.Step.Replay.Target.After)
		return nil
	})
	if err != nil || holdProgress.ID == holdID || !slices.Equal(states, []belief.State{belief.Supported, belief.Refuted}) {
		t.Fatal(states, err)
	}
	// A later discovery row defeats both rules. A disagreement-only queue
	// would lose it. A checkpoint must reproduce it after reports are edited.
	for i := 1000; ; i++ {
		k := fmt.Sprint(i)
		if !belief.ValidationKey(k) {
			rows = append(rows, autoRow{k, "alert", `{"hot":false,"wet":false}`})
			break
		}
	}
	for i, r := range rows {
		rows[i].doc = strings.TrimSuffix(r.doc, "}") + fmt.Sprintf(`,"fan":%t,"frequent":%t,"noisy":%t}`, r.text == "alert" || i == 6, i != len(rows)-1, i >= 2)
		// A sparse field fits the new exception and has a larger contrast
		// than fan, but loses four previously supported discovery cases.
		if i < 2 || i >= 6 {
			rows[i].doc = strings.TrimSuffix(rows[i].doc, "}") + fmt.Sprintf(`,"sparse":%t}`, r.text == "alert")
		}
	}
	store, parent, advance := autoFixture(t, rows, len(rows)-1)
	pair, err := q.Run(ctx, store, parent, "reader", "joint", "prediction")
	if err != nil {
		t.Fatal(err)
	}
	cut := advance()
	step, err := pair.Review.Recheck(ctx, cut)
	if err != nil {
		t.Fatal(err)
	}
	want := []belief.CounterexampleUpdate{{Key: rows[len(rows)-1].key, After: belief.VerdictPair{Left: belief.Contradicts, Right: belief.Contradicts}}}
	if len(step.Divergences) != 0 || !slices.Equal(step.Counterexamples, want) {
		t.Fatal(step.Counterexamples)
	}
	clear(step.Counterexamples)
	clear(step.Target.Changes)
	id, err := step.SaveCheckpoint(ctx, store)
	if err != nil {
		t.Fatal(err)
	}
	restored, err := semantic.OpenReplayCheckpoint(ctx, store, id, 0)
	if err != nil {
		t.Fatal(err)
	}
	got, err := restored.CounterexampleUpdates(ctx)
	if err != nil || !slices.Equal(got, want) {
		t.Fatal(got, err)
	}
	head, err := branch.Create(ctx, store, "new-base", "reader", dependency.Input{Snapshot: cut})
	if err != nil {
		t.Fatal(err)
	}
	auto, err := pair.Review.ExploreNext(ctx, store, head, autoQuery(), "reader", "autonomous", "prediction")
	if err != nil || auto.Mode != semantic.ChallengedPrediction || auto.Competition.NewDisagreements != 1 {
		t.Fatal(auto.Mode, err)
	}
	decision, err := auto.NextStudy()
	selectedRefs, refErr := auto.Competition.Review.Revisions()
	if err != nil || refErr != nil || !decision.FollowChallenge || decision.Revisions != selectedRefs || decision.NewMatches != 1 || decision.PriorSupport.Supports != 6 {
		t.Fatal(decision, err, refErr)
	}
	edited := auto
	edited.Replay = semantic.ExperimentReplay{}
	edited.Competition = semantic.Competition{}
	edited.Mode = semantic.RecheckedOnly
	followed, err := edited.ExploreNext(ctx, store, parent, autoQuery(), "reader", "follow", "prediction")
	if err != nil {
		t.Fatal(err)
	}
	explicit, err := auto.Competition.Review.ExploreNext(ctx, store, parent, autoQuery(), "reader", "explicit", "prediction")
	if err != nil {
		t.Fatal(err)
	}
	checkResume(t, followed, explicit)
	studyID, err := edited.SaveStudyCheckpoint(ctx, store)
	if err != nil {
		t.Fatal(err)
	}
	again, err := auto.SaveStudyCheckpoint(ctx, store)
	if err != nil || again != studyID {
		t.Fatal("mutable selection", err)
	}
	manifest, err := semantic.OpenStudyCheckpoint(ctx, store, studyID)
	if err != nil || manifest.Decision != decision || manifest.ReplayID != id || manifest.Mode != semantic.ChallengedPrediction || manifest.OriginID == "" {
		t.Fatal(manifest, err)
	}
	unavailable := missingStudyChild{Store: store, id: manifest.OriginID}
	if baseline, rounds, err := semantic.OpenStudyDiscovery(ctx, unavailable, studyID, 1, 1); !errors.Is(err, evidence.ErrEvidence) || baseline != nil || rounds != nil {
		t.Fatal("missing selected origin", err)
	}
	rounds, err := semantic.StudyDiscoveryHistory(ctx, store, studyID, "", 1, 1)
	if err != nil || len(rounds) != 1 || rounds[0].Switch == nil || rounds[0].Switch.Predictions.Revisions != selectedRefs || rounds[0].To == selectedRefs || !slices.Equal(rounds[0].Updates, want) || len(rounds[0].Switch.Counterexamples.Cases) != 1 {
		t.Fatal("lost switch evidence", err)
	}
	if _, err := semantic.ResumeStudy(ctx, unavailable, studyID, parent, autoQuery(), "reader", "missing", "prediction"); !errors.Is(err, evidence.ErrEvidence) {
		t.Fatal("silently switched lineage", err)
	}
	continued, err := semantic.ResumeStudy(ctx, store, studyID, parent, autoQuery(), "reader", "continued", "prediction")
	if err != nil {
		t.Fatal(err)
	}
	streamQuery := autoQuery()
	streamQuery.ReuseExact = true
	stopStream := errors.New("stop after save")
	failed, err := streamQuery.FollowStudy(ctx, store, studyID, "reader", "stream", "prediction", studyFeed(head, parent, head), func(semantic.StudyProgress) error { return stopStream })
	if !errors.Is(err, stopStream) || failed.ID == studyID {
		t.Fatal(failed.ID, err)
	}
	savedStream, err := continued.SaveStudyCheckpoint(ctx, store)
	if err != nil || savedStream != failed.ID {
		t.Fatal(savedStream, failed.ID, err)
	}
	var accepted []string
	streamed, err := streamQuery.FollowStudy(ctx, store, studyID, "reader", "stream", "prediction", studyFeed(head, parent, parent, head), func(p semantic.StudyProgress) error {
		accepted = append(accepted, p.ID)
		p.Step.Replay.FromSnapshot = "edited"
		p.Step.Competition = semantic.Competition{}
		return nil
	})
	if err != nil || !slices.Equal(accepted, []string{failed.ID, streamed.ID}) {
		t.Fatal(accepted, err)
	}
	restarted, err := streamQuery.FollowStudy(ctx, store, failed.ID, "reader", "stream", "prediction", studyFeed(parent, head), nil)
	if err != nil || restarted.ID != streamed.ID {
		t.Fatal(restarted.ID, streamed.ID, err)
	}
	checkResume(t, restarted.Step, streamed.Step)
	if id, err := restarted.Step.SaveStudyCheckpoint(ctx, store); err != nil || id != streamed.ID {
		t.Fatal(id, err)
	}
	if rounds, err := semantic.StudyHistory(ctx, store, streamed.ID, studyID, 2); err != nil || len(rounds) != 2 || rounds[1].ParentID != failed.ID {
		t.Fatal(rounds, err)
	}
	checkResume(t, continued, followed)
	checkStudyLineage(t, store, studyID, continued, followed)
	checkActiveStudy(t, store, studyID, auto)
	view, err := semantic.OpenStudyCounterexamples(ctx, store, studyID)
	if err != nil {
		t.Fatal(err)
	}
	oldRefs := []semantic.StudyCaseRef{{Hypothesis: restored.Target.Hypothesis().ID(), Key: want[0].Key}, {Hypothesis: restored.Source.Hypothesis().ID(), Key: want[0].Key}}
	matched, err := view.MatchPending(ctx, restored, append(oldRefs, oldRefs[0]))
	if err != nil || len(matched) != 3 || matched[0] != matched[2] {
		t.Fatal(matched, err)
	}
	if matched[0].Selected.State != semantic.StudyCasePresent || matched[0].Selected.Hypothesis != auto.Competition.Review.Target.Hypothesis().ID() || matched[0].Selected.Hypothesis == oldRefs[0].Hypothesis || matched[1].Selected.State != semantic.StudyCaseUntracked {
		t.Fatal("linked a different predicate", matched)
	}
	if partial, err := view.MatchPending(ctx, restored, []semantic.StudyCaseRef{oldRefs[0], {Hypothesis: oldRefs[0].Hypothesis, Key: last.key}}); !errors.Is(err, belief.ErrInvalid) || partial != nil {
		t.Fatal("holdout leaked", err)
	}
	stricter := q
	stricter.Policy.MinValidation++
	otherPolicy, err := stricter.Run(ctx, store, head, "reader", "stricter", "prediction")
	if err != nil {
		t.Fatal(err)
	}
	if links, err := view.MatchPending(ctx, otherPolicy.Review, oldRefs); err != nil || len(links) != 2 || links[0].Selected.State != semantic.StudyCaseUntracked {
		t.Fatal("different policy", links, err)
	}
	if _, err := view.MatchPending(ctx, pair.Review, oldRefs); !errors.Is(err, belief.ErrInvalid) {
		t.Fatal("different cut", err)
	}

	if _, err := (semantic.ExplorationStep{}).NextStudy(); !errors.Is(err, belief.ErrInvalid) {
		t.Fatal(err)
	}
	// Reversing the evidence cut withdraws the new case. Rechecking the
	// original lineage must not promote the proposed pair or fork on removal.
	reverse, err := auto.Replay.ExploreNext(ctx, store, parent, autoQuery(), "reader", "withdraw", "prediction")
	if err != nil || reverse.Mode != semantic.RecheckedOnly || len(reverse.Replay.Counterexamples) != 1 || reverse.Replay.Counterexamples[0].Before != want[0].After {
		t.Fatal(reverse.Mode, err)
	}
	// The same starting snapshot on the unselected pair cannot be linked.
	if _, err := reverse.SaveStudyCheckpointAfter(ctx, store, studyID); !errors.Is(err, belief.ErrInvalid) {
		t.Fatal("joined different study on same cut", err)
	}
	counted := &manifestCounter{Store: store, id: cut.ID()}
	resumed, err := semantic.ResumeExploration(ctx, counted, id, parent, autoQuery(), "reader", "resume", "prediction")
	if err != nil || counted.reads != 1 {
		t.Fatal(err, counted.reads)
	}
	checkResume(t, resumed, reverse)
	history := checkHistory(t, store, pair.Review, auto.Replay, resumed.Replay)
	if history[0].From.Snapshot != history[1].To.Snapshot || !slices.Equal(history[0].Updates, want) {
		t.Fatal("lost temporary contradiction", history)
	}
	wrong := autoQuery()
	wrong.Since = parent.Snapshot()
	if _, err := semantic.ResumeExploration(ctx, store, id, parent, wrong, "reader", "resume", "prediction"); !errors.Is(err, belief.ErrInvalid) {
		t.Fatal(err)
	}
	if _, err := semantic.ResumeExploration(ctx, store, strings.Repeat("0", 64), parent, autoQuery(), "reader", "resume", "prediction"); err == nil {
		t.Fatal("accepted missing checkpoint")
	}
	fallback := q
	fallback.Schema = semantic.ContextSchema{"notes": {"alarm": {Pattern: "alert"}, "exact": {Pattern: "^alert$"}}, "facts": {"temp": {Path: "/hot", Boolean: true}, "rain": {Path: "/wet", Boolean: true}, "fan": {Path: "/fan", Boolean: true}}}
	fallback.MaxPairs = 1
	if _, err := pair.Review.ExploreNext(ctx, store, head, fallback, "reader", "other", "prediction"); !errors.Is(err, belief.ErrPairLimit) {
		t.Fatal("budget error swallowed", err)
	}
	delete(fallback.Schema["notes"], "alarm")
	fallback.MaxPairs = 3
	other, err := pair.Review.ExploreNext(ctx, store, head, fallback, "reader", "other", "prediction")
	if err != nil || other.Mode != semantic.ExploredChanges || other.Competition.Choices[0].With.Rule.If.Field != "exact" {
		t.Fatal(other.Mode, err)
	}
	q.Focus, err = step.CounterexampleFocus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	runFocus := func() (semantic.Competition, error) {
		return q.Run(ctx, store, head, "reader", "alternative", "prediction")
	}
	if _, err := runFocus(); !errors.Is(err, belief.ErrInvalid) {
		t.Fatal("missing previous cut", err)
	}
	q.Since = cut
	if _, err := runFocus(); !errors.Is(err, belief.ErrInvalid) {
		t.Fatal("mismatched cut", err)
	}
	q.Since = parent.Snapshot()
	// Only the archived schema knows that "alarm" means alert. A tiny
	// refreshed vocabulary must still retain that definition after restart.
	retry := autoQuery()
	retry.Since = parent.Snapshot()
	retry.Focus, err = restored.CounterexampleFocus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	retry.Vocabulary.Limit = 1
	if _, err := retry.Run(ctx, store, head, "reader", "limited", "prediction"); !errors.Is(err, semantic.ErrNoCompetition) {
		t.Fatal(err)
	}
	retry.Vocabulary.Limit = 2
	retry.MaxPairs = 2
	limited, err := retry.Run(ctx, store, head, "reader", "limited", "prediction")
	if err != nil {
		t.Fatal(err)
	}
	x, _, err := semantic.OpenExperiment(ctx, store, limited.Heads[0], "prediction")
	if err != nil || len(x.Schema["notes"]) != 1 || len(x.Schema["facts"]) != 2 || x.Rule.If.Field != "alarm" || x.Schema["notes"]["alarm"].Pattern != "alert" || limited.Choices[1].With.Rule.Then.Field != "/fan" {
		t.Fatal(x, err)
	}
	q.MaxPairs = 4
	q.Schema["facts"]["alias"] = q.Schema["facts"]["rain"]
	if _, err := runFocus(); !errors.Is(err, semantic.ErrNoCompetition) {
		t.Fatal("recycled prediction", err)
	}
	q.MaxPairs = 5
	q.Schema["facts"]["aaa"] = semantic.Feature{Path: "/sparse", Boolean: true}
	sparse, err := q.Run(ctx, store, head, "reader", "sparse", "prediction")
	if err != nil || sparse.PriorSupport != (belief.Counts{Supports: 2, Unknown: 4}) {
		t.Fatal(sparse.PriorSupport, err)
	}
	sparseQuery := q
	sparseQuery.Focus, sparseQuery.Since = nil, nil
	sparseStep, err := pair.Review.ExploreNext(ctx, store, head, sparseQuery, "reader", "sparse-step", "prediction")
	if err != nil || sparseStep.Mode != semantic.ChallengedPrediction {
		t.Fatal(err, sparseStep.Mode)
	}
	for _, candidate := range []semantic.ExplorationStep{sparseStep, reverse, other} {
		saved, err := candidate.SaveStudyCheckpoint(ctx, store)
		if err != nil {
			t.Fatal(err)
		}
		checkActiveStudy(t, store, saved, candidate)
		keep, err := candidate.NextStudy()
		refs, refErr := candidate.Replay.Revisions()
		if err != nil || refErr != nil || keep.FollowChallenge || keep.Revisions != refs {
			t.Fatal(keep, err, refErr)
		}
		if candidate.Mode == semantic.ChallengedPrediction && (keep.NewMatches != 1 || keep.PriorSupport.Unknown != 4) {
			t.Fatal(keep)
		}
	}
	q.Schema["facts"]["cooling"] = semantic.Feature{Path: "/fan", Boolean: true}
	alt, err := runFocus()
	if err != nil {
		t.Fatal(err)
	}
	if alt.PriorSupport != (belief.Counts{Supports: 6}) || alt.ExampleKey != want[0].Key || alt.RankedCases != 1 || alt.NewDisagreements != 1 || alt.Choices[1].With.Rule.Then.Field != "cooling" {
		t.Fatal(alt)
	}
	trace, err := alt.Review.Explain(alt.ExampleKey)
	if err != nil || trace.Target.Witness.Verdict != belief.Contradicts || trace.Source.Witness.Verdict != belief.Supports {
		t.Fatal(trace, err)
	}

}

func TestAutoExploreSince(t *testing.T) {
	ctx := t.Context()
	var initial []autoRow
	var hold string
	for i := 0; len(initial) < 12 || hold == ""; i++ {
		k := fmt.Sprint(i)
		if belief.ValidationKey(k) {
			hold = k
			continue
		}
		n := len(initial)
		text := "clear"
		if n < 6 {
			text = "alert"
		}
		initial = append(initial, autoRow{k, text, fmt.Sprintf(`{"a":%t,"b":%t}`, n < 6, n > 0 && n < 6)})
	}
	first := initial[0].key
	for _, tc := range []struct {
		name, key, doc string
		want           int
	}{
		{"holdout", hold, `{"a":false,"b":true}`, 0},
		{"metadata", first, `{"a":true,"b":false,"other":42}`, 0},
		{"incomplete", first, `{"a":true}`, 0},
		{"reversal", first, `{"a":false,"b":true}`, 1},
		{"first split", initial[1].key, `{"a":false,"b":true}`, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			batch := append(initial, autoRow{tc.key, "alert", tc.doc})
			if tc.key != hold {
				// An opposite holdout verdict must never inflate the discovery total.
				batch = append(batch, autoRow{hold, "alert", `{"a":true,"b":false}`})
			}
			db, base, next := autoFixture(t, batch, len(initial))
			head, err := branch.Create(ctx, db, "latest", "reader", dependency.Input{Snapshot: next()})
			if err != nil {
				t.Fatal(err)
			}
			q := autoQuery()
			q.Since = base.Snapshot()
			q.Schema = semantic.ContextSchema{"notes": {"trigger": {Pattern: "alert"}}, "facts": {"left": {Path: "/a", Boolean: true}, "right": {Path: "/b", Boolean: true}}}
			out, err := q.Run(ctx, db, head, "reader", "focus", "question")
			if tc.want == 0 {
				if !errors.Is(err, semantic.ErrNoCompetition) || out.Heads[0] != nil {
					t.Fatal(err, out.Heads)
				}
				return
			}
			if err != nil || out.RankedCases != 1 || out.NewDisagreements != 1 || out.Disagreements != tc.want || out.ExampleKey != tc.key || out.PriorSnapshot != base.Snapshot().ID() {
				t.Fatal(err, out)
			}
		})
	}
}

func TestAutoExploreNestedText(t *testing.T) {
	ctx := t.Context()
	// The same word occurs in a property name and a constant sibling. Only the
	// nested message changes. The null holdout predicate stays unknown.
	const normal = `{"alert":"alert","ticket":{"a/b~":"normal"}}`
	const active = `{"alert":"alert","ticket":{"a/b~":"alert"}}`
	var rows []autoRow
	var hold string
	for i := 0; len(rows) < 12 || hold == ""; i++ {
		key := fmt.Sprint(i)
		if belief.ValidationKey(key) {
			hold = key
			continue
		}
		n := len(rows)
		note := normal
		if n >= 1 && n <= 6 {
			note = active
		}
		rows = append(rows, autoRow{key, note, fmt.Sprintf(`{"red":%t,"blue":%t}`, n <= 6, n >= 1 && n <= 6)})
	}
	rows = append(rows, autoRow{hold, `{"alert":"alert","ticket":{"a/b~":null}}`, `{"red":false,"blue":true}`})
	changed := rows[0]
	changed.text = active
	db, base, next := autoFixture(t, append(rows, changed), len(rows))
	head, err := branch.Create(ctx, db, "current", "reader", dependency.Input{Snapshot: next()})
	if err != nil {
		t.Fatal(err)
	}
	q := autoQuery()
	q.JSONText = true
	q.Since = base.Snapshot()
	out, err := q.Run(ctx, db, head, "reader", "nested", "prediction")
	if err != nil {
		t.Fatal(err)
	}
	if out.ExampleKey != changed.key || out.NewDisagreements != 1 || out.RankedCases != 1 {
		t.Fatal(out)
	}
	for _, b := range []*belief.Belief{out.Review.Target, out.Review.Source} {
		if b.Verification().Validation.Unknown != 1 {
			t.Fatal(b.Verification())
		}
	}
	for _, h := range out.Heads {
		reopened, err := branch.Open(ctx, db, h.Name())
		if err != nil {
			t.Fatal(err)
		}
		exp, b, err := semantic.OpenExperiment(ctx, db, reopened, "prediction")
		if err != nil {
			t.Fatal(err)
		}
		obs, err := exp.Schema.Trace(b, changed.key)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(obs, func(o semantic.Observation) bool {
			return o.Source == q.Domain && o.Path == "/ticket/a~1b~0" && o.Sample == "alert" && o.Value == "true"
		}) {
			t.Fatal(obs)
		}
	}
}

type manifestCounter struct {
	branch.Store
	id    string
	reads int
}

func (c *manifestCounter) GetVersion(k string, n uint64) (evidence.Version, bool, error) {
	if strings.HasSuffix(k, c.id) {
		c.reads++
	}
	return c.Store.GetVersion(k, n)
}

func checkResume(t *testing.T, got, want semantic.ExplorationStep) {
	t.Helper()
	gd, ge := got.NextStudy()
	wd, we := want.NextStudy()
	if ge != nil || we != nil || gd != wd {
		t.Fatal("decision differs", gd, wd, ge, we)
	}
	g, err := got.Replay.Revisions()
	if err != nil {
		t.Fatal(err)
	}
	w, err := want.Replay.Revisions()
	if err != nil || g != w || got.Mode != want.Mode || got.Competition.FocusAttempts != want.Competition.FocusAttempts || got.Competition.Origins != want.Competition.Origins || got.Competition.OriginExamples != want.Competition.OriginExamples || got.Competition.CoverageFallback != want.Competition.CoverageFallback || got.Competition.ExampleKey != want.Competition.ExampleKey || !slices.Equal(got.Replay.Counterexamples, want.Replay.Counterexamples) {
		t.Fatal("checkpoint and live exploration diverged", err)
	}
	for i, h := range want.Competition.Heads {
		if h != nil && (got.Competition.Heads[i] == nil || h.ID() != got.Competition.Heads[i].ID()) {
			t.Fatal("different branch on resume")
		}
	}
}

func checkHistory(t *testing.T, db branch.Store, initial semantic.ExperimentReview, first, last semantic.ExperimentReplay) []semantic.CounterexampleRound {
	t.Helper()
	ctx := t.Context()
	start, err := initial.Revisions()
	if err != nil {
		t.Fatal(err)
	}
	mid, err := first.Revisions()
	if err != nil {
		t.Fatal(err)
	}
	end, err := last.Revisions()
	if err != nil {
		t.Fatal(err)
	}
	id, err := last.SaveCheckpoint(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	counted := &manifestCounter{Store: db, id: mid.Snapshot}
	view, err := semantic.OpenReplayCheckpoint(ctx, counted, id, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := view.CounterexampleHistory(ctx, start, 1); !errors.Is(err, semantic.ErrReplayLimit) || got != nil {
		t.Fatal(got, err)
	}
	if got, err := view.CounterexampleHistory(ctx, end, 1); err != nil || len(got) != 0 {
		t.Fatal(got, err)
	}
	bad := start
	bad.Source = mid.Source
	if got, err := view.CounterexampleHistory(ctx, bad, 3); !errors.Is(err, belief.ErrInvalid) || got != nil {
		t.Fatal(got, err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if got, err := view.CounterexampleHistory(cancelled, start, 2); !errors.Is(err, context.Canceled) || got != nil {
		t.Fatal(got, err)
	}
	counted.reads = 0
	got, err := view.CounterexampleHistory(ctx, start, 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("history intermediate manifest reads=%d", counted.reads)
	if counted.reads != 1 {
		t.Fatal("expected a single verified cut for both interpretations")
	}
	if len(got) != 2 || got[0].From != start || got[0].To != mid || got[1].From != mid || got[1].To != end || !slices.Equal(got[0].Updates, first.Counterexamples) || !slices.Equal(got[1].Updates, last.Counterexamples) {
		t.Fatal("missed history or wrong order", err)
	}
	return got
}

// The changed row keeps its text. Only the structured result changes.
// Two frequent but unrelated words used to consume both trigger slots.
func TestAutoExploreChangedTrigger(t *testing.T) {
	ctx := t.Context()
	for _, nested := range []bool{false, true} {
		t.Run(fmt.Sprint(nested), func(t *testing.T) {
			var rows []autoRow
			for i := 0; len(rows) < 16; i++ {
				key := fmt.Sprint(i)
				if belief.ValidationKey(key) {
					continue
				}
				match := len(rows) < 5
				text := "routine common"
				if match {
					text = "signal"
				}
				if nested {
					text = fmt.Sprintf(`{"items":[{"note":%q}]}`, text)
				}
				rows = append(rows, autoRow{key, text, fmt.Sprintf(`{"a":%t,"b":%t}`, match, match)})
			}
			changed := rows[0]
			changed.doc = `{"a":true,"b":false}`
			if nested {
				// Same outcomes, newly activated text trigger.
				rows[0].doc = changed.doc
				rows[0].text = rows[10].text
			} else {
				// Both sides observed before, now reversed.
				rows[0].doc = `{"a":false,"b":true}`
			}
			// The common words also occur on changed rows, but neither
			// agreement nor a missing outcome is evidence of opposition.
			agree, missing := rows[10], rows[11]
			agree.doc = `{"a":false,"b":false,"other":null}`
			missing.doc = `{"a":false}`
			// An unrelated edit preserves an existing opposition. It
			// cannot activate a trigger when the note is unchanged.
			rows[12].doc = `{"a":true,"b":false}`
			stale := rows[12]
			stale.doc = `{"a":true,"b":false,"other":null}`
			db, base, next := autoFixture(t, append(rows, changed, agree, missing, stale), len(rows))
			head, err := branch.Create(ctx, db, "current", "reader", dependency.Input{Snapshot: next()})
			if err != nil {
				t.Fatal(err)
			}
			q := autoQuery()
			q.JSONText = nested
			q.Since = base.Snapshot()
			q.Vocabulary.Limit = 2
			q.MaxPairs = 4
			out, err := q.Run(ctx, db, head, "reader", "changed", "prediction")
			if err != nil {
				t.Fatal(err)
			}
			if nested && out.Origins.Activated != 1 || !nested && out.Origins.Reversed != 1 {
				t.Fatal(out.Origins)
			}
			if out.ExampleKey != changed.key || out.NewDisagreements != 1 || out.RankedCases != 4 || !strings.Contains(out.Choices[0].With.Rule.If.Field, "signal") {
				t.Fatal(out)
			}
		})
	}
}

// The two most frequent fields agree on the only changed case. A lower
// frequency field gives a testable alternative, unless the array is partial.
func TestAutoExploreChangedOutcome(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct {
		name, items string
		want        bool
		padding     int
	}{
		{"opposed", `["other", "other"]`, true, 0},
		{"persisting opposition", `[]`, true, 0},
		{"persisting plus partial", `[null]`, false, 0},
		{"partial", `["other", null]`, false, 0},
		{"empty", `[]`, true, 0},
		{"third block", `[]`, true, 128},
		{"mask budget", `[]`, false, 128},
		{"third block partial", `[null]`, false, 128},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var rows []autoRow
			for i := 0; len(rows) < 18; i++ {
				k := fmt.Sprint(i)
				if belief.ValidationKey(k) {
					continue
				}
				n := len(rows)
				note, items := "normal", `[]`
				if n < 7 {
					note, items = "signal", `["part.x"]`
				}
				rows = append(rows, autoRow{k, note, fmt.Sprintf(`{"a":%t,"b":%t,"paths":%s}`, n < 9, n < 8, items)})
			}
			changed := rows[0]
			changed.doc = fmt.Sprintf(`{"a":true,"b":true,"paths":%s}`, tc.items)
			if strings.HasPrefix(tc.name, "persisting") {
				// The top two fields already disagreed here. Only the
				// lower-frequency path can supply a new disagreement.
				rows[0].doc = `{"a":true,"b":false,"paths":["part.x"]}`
				changed.doc = fmt.Sprintf(`{"a":true,"b":false,"paths":%s}`, tc.items)
			}
			// Prefix keys sort before the witness. All padding outcomes agree.
			var updates []autoRow
			for i := 0; len(updates) < tc.padding; i++ {
				k := fmt.Sprintf("!%04d", i)
				if belief.ValidationKey(k) {
					continue
				}
				r := autoRow{k, "normal", `{"a":false,"b":false,"paths":[]}`}
				rows = append(rows, r)
				r.text += " "
				updates = append(updates, r)
			}
			db, base, next := autoFixture(t, append(rows, append(updates, changed)...), len(rows))
			head, err := branch.Create(ctx, db, "current", "reader", dependency.Input{Snapshot: next()})
			if err != nil {
				t.Fatal(err)
			}
			q := autoQuery()
			q.Since = base.Snapshot()
			q.Vocabulary.Limit = 2
			q.MaxPairs = 4
			if tc.name == "mask budget" {
				q.Vocabulary.MaxDistinct = 3
			}
			out, err := q.Run(ctx, db, head, "reader", "split", "prediction")
			if !tc.want {
				if !errors.Is(err, semantic.ErrNoCompetition) || out.Heads[0] != nil {
					t.Fatal(out, err)
				}
				return
			}
			if err != nil || out.NewDisagreements != 1 || out.ExampleKey != changed.key || out.RankedCases != tc.padding+1 {
				t.Fatal(err, out.ExampleKey)
			}
		})
	}
}

// A perfect but sparse association should not hide a disagreement between
// two other observed predictions on the same discovery case.
func TestAutoExploreSparseLeader(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct {
		name, doc, want string
		sparseOutside   int
	}{
		{"sparse", `{"b":true,"c":false}`, "/b", 0},
		{"irrelevant updates", `{"b":true,"c":false}`, "/b", 0},
		{"agreement updates", `{"b":true,"c":false}`, "/b", 0},
		{"missing outside trigger", `{"b":true,"c":false}`, "/b", 1},
		{"contradiction counts as observed", `{"b":true,"c":false}`, "/c", 2},
		{"equal coverage different rows", `{"b":true,"c":false}`, "/b", -1},
		{"no opposition", `{"a":null,"b":true,"c":true}`, "", 0},
		{"single observation", `{"b":true}`, "", 0},
		{"primary", `{"a":true,"b":true,"c":false}`, "/a", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var rows []autoRow
			for i := 0; len(rows) < 16; i++ {
				key := fmt.Sprint(i)
				if belief.ValidationKey(key) {
					continue
				}
				n := len(rows)
				note := "quiet"
				if n < 7 {
					note = "signal"
				}
				rows = append(rows, autoRow{key, note, fmt.Sprintf(`{"a":%t,"b":%t,"c":%t}`, n < 7, n < 8, n < 7)})
			}
			if tc.sparseOutside < 0 {
				// All three predictions cover six triggered cases. A is
				// missing on the changed row, B and C on a different row.
				rows[1].doc = `{"a":true}`
			}
			if tc.sparseOutside >= 1 {
				// All three have one missing observation. Only the leader
				// is missing a row on which the condition actually fires.
				rows[len(rows)-1].doc = `{"a":false}`
			}
			if tc.sparseOutside == 2 {
				// B and C each have six supports and two missing outcomes.
				// Only C also observes a contradiction on a triggered row.
				rows[1].doc = `{"a":true,"c":true}`
				rows[len(rows)-2].doc = `{"a":false,"b":false}`
			}
			changed := rows[0]
			changed.doc = tc.doc
			updates := []autoRow{changed}
			if tc.name == "irrelevant updates" {
				// The leader dominates raw coverage on changed rows,
				// but neither extra row can distinguish two predictions.
				updates = append(updates,
					autoRow{rows[1].key, "signal", `{"a":true,"b":null}`},
					autoRow{rows[2].key, "signal", `{"a":true,"c":null}`})
			}
			if tc.name == "agreement updates" {
				for i := 1; i <= 4; i++ {
					doc := `{"a":true,"b":true}`
					if i%2 == 0 {
						doc = `{"a":true,"c":true}`
					}
					updates = append(updates, autoRow{rows[i].key, "signal", doc})
				}
			}
			db, root, next := autoFixture(t, append(rows, updates...), len(rows))
			head, err := branch.Create(ctx, db, "current", "reader", dependency.Input{Snapshot: next()})
			if err != nil {
				t.Fatal(err)
			}
			q := autoQuery()
			q.Since = root.Snapshot()
			out, err := q.Run(ctx, db, head, "reader", "test", "prediction")
			if tc.want == "" {
				if !errors.Is(err, semantic.ErrNoCompetition) || out.Heads[0] != nil {
					t.Fatal(err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			other := "/c"
			if tc.want == "/c" {
				other = "/b"
			}
			if out.CoverageFallback != (tc.want != "/a") || out.Choices[0].With.Rule.Then.Field != tc.want || out.Choices[1].With.Rule.Then.Field != other || out.NewDisagreements != 1 || out.ExampleKey != changed.key {
				t.Fatal(out.Choices)
			}
			if out.Review.Target.SnapshotID() != out.Review.Source.SnapshotID() || out.Review.Target.SnapshotID() != head.Snapshot().ID() {
				t.Fatal("different evidence")
			}
		})
	}
}

func checkOriginWitnesses(t *testing.T, db branch.Store, c semantic.Competition) {
	t.Helper()
	keys := c.OriginExamples.Keys()
	examples, prior := c.OriginExamples, c.PriorSnapshot
	counted := &manifestCounter{Store: db, id: prior}
	c.PriorSnapshot, c.OriginExamples, c.Review, c.Choices = "", semantic.DisagreementExamples{}, semantic.ExperimentReview{}, [2]belief.Association{}
	traces, err := c.ExplainOrigins(t.Context(), counted)
	if err != nil || len(traces) != len(keys) || counted.reads != 1 {
		t.Fatal(err, counted.reads)
	}
	for i, tr := range traces {
		current := tr.Current
		pair := belief.VerdictPair{Left: current.Target.Witness.Verdict, Right: current.Source.Witness.Verdict}
		if tr.Key != keys[i] || tr.PriorSnapshot != prior || current.Target.Witness.Key != tr.Key || belief.ValidationKey(keys[i]) || !pair.Opposed() {
			t.Fatal("wrong origin", tr.Key)
		}
		a, b := tr.PriorLeader, tr.PriorChallenger
		switch tr.Key {
		case examples.PreviouslyUnaligned:
			if len(tr.Missing) == 0 || tr.PriorTrigger != nil {
				t.Fatal(tr.Key)
			}
		case examples.UncertainAlignment:
			if len(tr.Unconfirmed) == 0 || len(tr.Missing) != 0 || tr.PriorTrigger != nil {
				t.Fatal(tr.Key)
			}
		case examples.Activated:
			if tr.PriorTrigger == nil || tr.PriorTrigger.Value != "false" || a != nil || b != nil {
				t.Fatal(tr.Key)
			}
		case examples.Unknown:
			if a != nil && b != nil {
				t.Fatal("stale observation", tr.Key)
			}
		case examples.Split, examples.Reversed:
			if len(tr.PriorPins) != 2 || a == nil || b == nil || (a.Value == b.Value) != (tr.Key == examples.Split) {
				t.Fatal(tr.Key)
			}
			if tr.Key == examples.Reversed && a.Value == current.Target.Then.Observed.Value {
				t.Fatal("unchanged leader", tr.Key)
			}
		}
	}
	id, err := c.SaveOriginCheckpoint(t.Context(), db)
	if err != nil {
		t.Fatal(err)
	}
	again, err := c.SaveOriginCheckpoint(t.Context(), db)
	if err != nil || again != id {
		t.Fatal("unstable origin checkpoint", err)
	}
	counted.reads = 0
	report, err := semantic.OpenOriginCheckpoint(t.Context(), counted, id)
	if err != nil || counted.reads != 1 || report.Examples != examples || !reflect.DeepEqual(report.Traces, traces) {
		t.Fatal("origin round trip", err, counted.reads)
	}
	if _, err := semantic.OpenReplayCheckpoint(t.Context(), db, id, 0); err == nil {
		t.Fatal("origin substituted for replay")
	}
	if bad, err := semantic.OpenOriginCheckpoint(t.Context(), db, strings.Repeat("0", 64)); err == nil || bad.Traces != nil {
		t.Fatal("missing origin accepted")
	}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if bad, err := semantic.OpenOriginCheckpoint(cancelled, db, id); !errors.Is(err, context.Canceled) || bad.Traces != nil {
		t.Fatal("cancelled origin returned", err)
	}
	if rows, err := c.ExplainOrigins(cancelled, db); rows != nil || !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}

}

func TestAutoExploreOrigins(t *testing.T) {
	ctx := t.Context()
	const agree = `{"a":true,"b":true}`
	const split = `{"a":true,"b":false}`
	var rows []autoRow
	for i := 0; len(rows) < 21; i++ {
		key := fmt.Sprint(i)
		if belief.ValidationKey(key) {
			continue
		}
		r := autoRow{key, "signal", agree}
		if len(rows) >= 10 {
			r.text = "quiet"
			r.doc = `{"a":false,"b":false}`
		}
		rows = append(rows, r)
	}
	rows[0].doc = `{"a":false,"b":true}`
	rows[2].text = "quiet"
	rows[3].doc = `{"a":true,"b":null}`
	rows[4].doc = split
	var updates []autoRow
	for _, i := range []int{0, 5, 2, 3, 4, 20, 1} {
		updates = append(updates, autoRow{rows[i].key, "signal ", split})
	}
	for _, complete := range []bool{true, false} {
		t.Run(strconv.FormatBool(complete), func(t *testing.T) {
			opts := kf.Options{DataDir: t.TempDir()}
			engine, err := kf.NewEmbedded(opts)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if engine != nil {
					engine.Close()
				}
			}()
			db, root, next := autoStreamCoverage(t, engine, rows[:20], complete)
			head, err := branch.Create(ctx, db, "current", "reader", dependency.Input{Snapshot: next(updates)})
			if err != nil {
				t.Fatal(err)
			}
			q := autoQuery()
			q.Since = root.Snapshot()
			out, err := q.Run(ctx, db, head, "reader", "test", "prediction")
			if err != nil {
				t.Fatal(err)
			}
			want := semantic.DisagreementOrigins{Activated: 1, Unknown: 1, Split: 2, Reversed: 1}
			examples := semantic.DisagreementExamples{Reversed: rows[0].key, Split: min(rows[1].key, rows[5].key), Activated: rows[2].key, Unknown: rows[3].key}
			if complete {
				examples.PreviouslyUnaligned = rows[20].key
				want.PreviouslyUnaligned = 1
			} else {
				want.UncertainAlignment = 1
				examples.UncertainAlignment = rows[20].key
			}
			keys := []string{rows[0].key, examples.Split, rows[2].key, rows[20].key, rows[3].key}
			if !complete {
				keys[3], keys[4] = keys[4], keys[3]
			}
			if out.OriginExamples != examples || !slices.Equal(out.OriginExamples.Keys(), keys) {
				t.Fatal(out.OriginExamples)
			}
			checkOriginWitnesses(t, db, out)
			if out.RankedCases != 7 || out.NewDisagreements != 6 || out.Disagreements != 7 || out.Origins != want {
				t.Fatal(out.RankedCases, out.NewDisagreements, out.Disagreements, out.Origins)
			}
			id, err := out.SaveOriginCheckpoint(ctx, db)
			if err != nil {
				t.Fatal(err)
			}
			fresh, err := branch.Create(ctx, db, "fresh", "reader", dependency.Input{Snapshot: next([]autoRow{{rows[0].key, "signal ", agree}})})
			if err != nil {
				t.Fatal(err)
			}
			live, err := out.Review.ExploreNext(ctx, db, fresh, autoQuery(), "reader", "next", "prediction")
			if err != nil || live.Mode != semantic.RecheckedOnly || len(live.Replay.Counterexamples) != 1 {
				t.Fatal(live.Mode, err)
			}
			studyID, err := live.SaveStudyCheckpoint(ctx, db)
			if err != nil {
				t.Fatal(err)
			}
			direct, err := live.ExploreNext(ctx, db, head, autoQuery(), "reader", "continued", "prediction")
			if err != nil {
				t.Fatal(err)
			}
			currentID := head.Snapshot().ID()
			if err := engine.Close(); err != nil {
				t.Fatal(err)
			}
			engine, err = kf.NewEmbedded(opts)
			if err != nil {
				t.Fatal(err)
			}
			current, err := branch.Open(ctx, engine, "current")
			if err != nil {
				t.Fatal(err)
			}
			retry := autoQuery()
			retry.ReuseExact = true
			fromStudy, err := semantic.ResumeStudy(ctx, engine, studyID, current, retry, "reader", "continued", "prediction")
			if err != nil {
				t.Fatal(err)
			}
			checkResume(t, fromStudy, direct)
			checkStudyLineage(t, engine, studyID, fromStudy, direct)
			checkActiveStudy(t, engine, studyID, live)
			report, err := semantic.OpenOriginCheckpoint(ctx, engine, id)
			if err != nil || report.Examples != examples || len(report.Traces) != len(keys) {
				t.Fatal("reopen", err)
			}
			reopened, err := branch.Open(ctx, engine, "fresh")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := semantic.ResumeOriginExploration(ctx, engine, id, reopened, q, "reader", "next", "prediction"); !errors.Is(err, belief.ErrInvalid) {
				t.Fatal("accepted the older origin baseline", err)
			}
			counted := &manifestCounter{Store: engine, id: currentID}
			resumed, err := semantic.ResumeOriginExploration(ctx, counted, id, reopened, autoQuery(), "reader", "next", "prediction")
			if err != nil || counted.reads != 1 || resumed.Replay.FromSnapshot != currentID {
				t.Fatal(err, counted.reads)
			}
			checkResume(t, resumed, live)
			replayID, err := resumed.Replay.SaveCheckpoint(ctx, engine)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := semantic.ResumeOriginExploration(ctx, engine, replayID, reopened, autoQuery(), "reader", "next", "prediction"); err == nil {
				t.Fatal("accepted replay in place of origin")
			}
		})
	}
}

type missingStudyChild struct {
	branch.Store
	id string
}

func (m missingStudyChild) GetVersion(k string, n uint64) (evidence.Version, bool, error) {
	if strings.HasSuffix(k, m.id) {
		return evidence.Version{}, false, nil
	}
	return m.Store.GetVersion(k, n)
}

func checkStudyLineage(t *testing.T, db branch.Store, parent string, resumed, live semantic.ExplorationStep) {
	t.Helper()
	ctx := t.Context()
	latest, err := resumed.SaveStudyCheckpoint(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	live.Replay.FromSnapshot = "edited"
	same, err := live.SaveStudyCheckpointAfter(ctx, db, parent)
	if err != nil || same != latest {
		t.Fatal("different decision on resume", err)
	}
	rounds, err := semantic.StudyHistory(ctx, db, latest, "", 2)
	if err != nil || len(rounds) != 2 || rounds[0].ID != parent || rounds[0].ParentID != "" || rounds[1].ID != latest || rounds[1].ParentID != parent || rounds[0].Decision.Revisions.Snapshot != resumed.Replay.FromSnapshot {
		t.Fatal("broken decision history", err)
	}
	feed, err := semantic.StudyCounterexampleHistory(ctx, db, latest, "", 2)
	if err != nil || len(feed) != 2 {
		t.Fatal("missing replay history", err)
	}
	discovery, err := semantic.StudyDiscoveryHistory(ctx, db, latest, "", 2, 8)
	if err != nil || len(discovery) != len(feed) {
		t.Fatal("missing collection history", err)
	}
	total, unknownChanges := 0, 0
	for i, entry := range feed {
		for _, change := range discovery[i].UnknownChanges {
			if belief.ValidationKey(change.Key) || slices.ContainsFunc(entry.Updates, func(u belief.CounterexampleUpdate) bool { return u.Key == change.Key }) {
				t.Fatal("duplicate or validation change")
			}
			unknownChanges++
		}
		if entry.StudyRound != rounds[i] {
			t.Fatal("incorrect round")
		}
		view, err := semantic.OpenReplayCheckpoint(ctx, db, entry.ReplayID, 0)
		if err != nil {
			t.Fatal(err)
		}
		reviews, err := view.ReviewRefresh(ctx, semantic.RefreshSelection{Budget: 8, DiscoveryOnly: true})
		if err != nil || !reflect.DeepEqual(discovery[i].StudyCounterexampleRound, entry) || !reflect.DeepEqual(discovery[i].Refresh, reviews) {
			t.Fatal("incorrect collection history", err)
		}
		for _, review := range reviews {
			if review.Request.Snapshot != entry.From.Snapshot || belief.ValidationKey(review.Request.Key) {
				t.Fatal("wrong collection cut")
			}
			total++
		}
		updates, err := view.CounterexampleUpdates(ctx)
		if err != nil || !slices.Equal(updates, entry.Updates) || entry.TargetHypothesis != view.Target.Hypothesis().ID() || entry.SourceHypothesis != view.Source.Hypothesis().ID() {
			t.Fatal("wrong discovery updates", err)
		}
		for _, u := range entry.Updates {
			if belief.ValidationKey(u.Key) {
				t.Fatal("holdout leaked")
			}
		}
	}
	if feed[1].From != feed[0].Decision.Revisions || (feed[1].From == feed[0].To) == feed[0].Decision.FollowChallenge || !slices.Equal(feed[1].Updates, resumed.Replay.Counterexamples) {
		t.Fatal("crossed hypothesis boundary")
	}
	t.Logf("discovery history requests=%d unknownChanges=%d", total, unknownChanges)
	if got, err := semantic.StudyDiscoveryHistory(ctx, db, latest, parent, 1, 8); err != nil || !reflect.DeepEqual(got, discovery[1:]) {
		t.Fatal("collection cursor", err)
	}
	if got, err := semantic.StudyDiscoveryHistory(ctx, missingStudyChild{Store: db, id: rounds[1].ReplayID}, latest, "", 2, 8); !errors.Is(err, evidence.ErrEvidence) || got != nil {
		t.Fatal("partial collection history", err)
	}
	if got, err := semantic.StudyDiscoveryHistory(ctx, db, latest, "", 2, 0); !errors.Is(err, belief.ErrInvalid) || got != nil {
		t.Fatal("invalid collection budget", err)
	}
	tail, err := semantic.StudyCounterexampleHistory(ctx, db, latest, parent, 1)
	if err != nil || !reflect.DeepEqual(tail, feed[1:]) {
		t.Fatal("cursor replay", err)
	}
	if got, err := semantic.StudyCounterexampleHistory(ctx, missingStudyChild{Store: db, id: rounds[1].ReplayID}, latest, "", 2); !errors.Is(err, evidence.ErrEvidence) || got != nil {
		t.Fatal("partial replay returned", err)
	}
	if got, err := semantic.StudyCounterexampleHistory(ctx, db, latest, "", 1); !errors.Is(err, semantic.ErrReplayLimit) || got != nil {
		t.Fatal("partial replay on budget", err)
	}
	t.Logf("study updates=%d/%d switch=%t", len(feed[0].Updates), len(feed[1].Updates), feed[0].Decision.FollowChallenge)
	last, err := semantic.StudyHistory(ctx, db, latest, parent, 1)
	if err != nil || !slices.Equal(last, rounds[1:]) {
		t.Fatal(last, err)
	}
	if got, err := semantic.StudyHistory(ctx, db, latest, "", 1); !errors.Is(err, semantic.ErrReplayLimit) || got != nil {
		t.Fatal(got, err)
	}
	if got, err := semantic.StudyHistory(ctx, db, latest, latest, 1); err != nil || len(got) != 0 {
		t.Fatal(got, err)
	}
	if got, err := semantic.StudyHistory(ctx, db, parent, latest, 2); !errors.Is(err, belief.ErrInvalid) || got != nil {
		t.Fatal(got, err)
	}
	if got, err := semantic.StudyHistory(ctx, missingStudyChild{Store: db, id: parent}, latest, "", 2); !errors.Is(err, evidence.ErrEvidence) || got != nil {
		t.Fatal(got, err)
	}
	if _, err := resumed.SaveStudyCheckpointAfter(ctx, db, latest); !errors.Is(err, belief.ErrInvalid) {
		t.Fatal("reparented saved step", err)
	}
	t.Logf("decision history rounds=%d switched=%t nextSwitch=%t", len(rounds), rounds[0].Decision.FollowChallenge, rounds[1].Decision.FollowChallenge)
}

func checkActiveStudy(t *testing.T, db branch.Store, id string, step semantic.ExplorationStep) {
	t.Helper()
	ctx := t.Context()
	decision, err := step.NextStudy()
	if err != nil {
		t.Fatal(err)
	}
	review := step.Competition.Review
	if !decision.FollowChallenge {
		record, err := semantic.OpenStudyCheckpoint(ctx, db, id)
		if err != nil {
			t.Fatal(err)
		}
		review, err = semantic.OpenReplayCheckpoint(ctx, db, record.ReplayID, 0)
		if err != nil {
			t.Fatal(err)
		}
	}
	left, right := review.Target, review.Source
	domain := left.Inventory()[left.Hypothesis().Domain]
	var want []semantic.StudyCounterexample
	for _, key := range domain.Keys() {
		x, _ := left.VerdictAt(key)
		y, _ := right.VerdictAt(key)
		if !belief.ValidationKey(key) && (x == belief.Contradicts || y == belief.Contradicts) {
			want = append(want, semantic.StudyCounterexample{Key: key, Verdicts: belief.VerdictPair{Left: x, Right: y}})
		}
	}
	counted := &manifestCounter{Store: db, id: decision.Revisions.Snapshot}
	view, err := semantic.OpenStudyCounterexamples(ctx, counted, id)
	if err != nil {
		t.Fatal(err)
	}
	audit, err := view.Verification(ctx)
	if err != nil || audit.Revisions != decision.Revisions || audit.TargetHypothesis != left.Hypothesis().ID() || audit.SourceHypothesis != right.Hypothesis().ID() || audit.Target != left.Verification() || audit.Source != right.Verification() {
		t.Fatal(audit, err)
	}
	defs, err := view.Predictions()
	if err != nil || defs.Revisions != audit.Revisions {
		t.Fatal(defs, err)
	}
	detached := review
	detached.Target, detached.Source = nil, nil
	if live, err := detached.Predictions(); err != nil || live != defs {
		t.Fatal("different archived definitions", err)
	}
	for i, b := range []*belief.Belief{left, right} {
		got := [2]semantic.StudyPrediction{defs.Target, defs.Source}[i]
		var rule belief.Implication
		h := b.Hypothesis()
		if json.Unmarshal(h.Parameters, &rule) != nil || got.Rule != rule || got.Hypothesis != h.ID() || got.Policy != b.Policy() {
			t.Fatal(got)
		}
	}
	t.Logf("selected definitions trigger=%q target=%q source=%q", defs.Target.Rule.If.Field, defs.Target.Rule.Then.Field, defs.Source.Rule.Then.Field)
	plan, err := view.PlanDiscoveryRefresh(ctx, 5)
	if err != nil {
		t.Fatal(err)
	}
	queue, err := view.OpenRefreshQueue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	all, err := review.PlanDiscoveryRefresh(ctx, math.MaxInt, false)
	if err != nil {
		t.Fatal(err)
	}
	inventory := left.Inventory()
	states := map[belief.GapAvailability]int{}
	var after semantic.StudyRefreshCursor
	seen := 0
	for {
		page, err := queue.Page(ctx, after, 2)
		if err != nil || page.Total != len(all) || len(page.Requests) > 2 {
			t.Fatal(page.Total, err)
		}
		for _, row := range page.Requests {
			if seen >= len(all) || !reflect.DeepEqual(row.Request, all[seen]) || belief.ValidationKey(row.Request.Key) {
				t.Fatal("wrong collection order")
			}
			wantState := belief.GapRecordUnconfirmed
			if row.Request.Pin != nil {
				wantState = belief.GapFieldUnavailable
			} else if inventory[row.Request.Source].Complete() {
				wantState = belief.GapRecordAbsent
			}
			if row.Availability != wantState {
				t.Fatal(row.Availability, wantState)
			}
			states[row.Availability]++
			if seen < len(plan) && !reflect.DeepEqual(row, plan[seen]) {
				t.Fatal("wrong collection prefix")
			}
			seen++
		}
		if page.Next == (semantic.StudyRefreshCursor{}) {
			break
		}
		if page.Next.Offset != seen || page.Next.Offset <= after.Offset || page.Next.StudyID != id {
			t.Fatal(page.Next)
		}
		after = page.Next
	}
	if seen != len(all) {
		t.Fatal(seen, len(all))
	}
	t.Logf("refresh queue records=%d availability=%v", seen, states)
	expectedPlan, err := review.PlanDiscoveryRefresh(ctx, 5, false)
	if err != nil || len(plan) != len(expectedPlan) {
		t.Fatal(err, len(plan))
	}
	for i, row := range plan {
		key := row.Request.Key
		a, _ := left.VerdictAt(key)
		b, _ := right.VerdictAt(key)
		if belief.ValidationKey(key) || !reflect.DeepEqual(row.Request, expectedPlan[i]) || row.Verdicts != (belief.VerdictPair{Left: a, Right: b}) || len(row.Cases) != len(row.Request.Needs) {
			t.Fatal(row)
		}
		status, err := view.Reconcile(ctx, row.Cases)
		if err != nil || len(status) != len(row.Cases) {
			t.Fatal(err)
		}
		for j, st := range status {
			if st.Key != key || st.Revision != row.Request.Needs[j].BeliefID || st.Verdict != belief.Unknown {
				t.Fatal(st)
			}
		}
	}
	expected := map[belief.VerdictPair][2]int{}
	for _, g := range review.Groups {
		pair := belief.VerdictPair{Left: g.Target, Right: g.Source}
		n := expected[pair]
		expected[pair] = [2]int{n[0] + g.Count - g.Validation, n[1] + g.Validation}
	}
	var opposed [2]int
	var prev belief.VerdictPair
	for _, g := range audit.Pairs {
		pair := g.Verdicts
		if pair.Left < prev.Left || pair.Left == prev.Left && pair.Right <= prev.Right || expected[pair] != [2]int{g.Discovery, g.Validation} {
			t.Fatal(g, expected)
		}
		if pair.Opposed() {
			opposed[0] += g.Discovery
			opposed[1] += g.Validation
		}
		delete(expected, pair)
		prev = pair
	}
	if len(expected) != 0 {
		t.Fatal(expected)
	}
	t.Logf("selected opposed discovery=%d validation=%d", opposed[0], opposed[1])
	if len(audit.Pairs) > 0 {
		audit.Pairs[0].Discovery = -1
		again, err := view.Verification(ctx)
		if err != nil || len(again.Pairs) == 0 || again.Pairs[0].Discovery < 0 {
			t.Fatal("mutable audit", err)
		}
	}
	// Carry outstanding cases by hypothesis, independently of left/right
	// position and of whether the study selected a different pair.
	manifest, err := semantic.OpenStudyCheckpoint(ctx, db, id)
	if err != nil {
		t.Fatal(err)
	}
	original, err := semantic.OpenReplayCheckpoint(ctx, db, manifest.ReplayID, 0)
	if err != nil {
		t.Fatal(err)
	}
	var pending []semantic.StudyCaseRef
	for _, old := range []*belief.Belief{original.Target, original.Source} {
		h := old.Hypothesis().ID()
		for k := range domain.KeysAfter("") {
			if value, _ := old.VerdictAt(k); value == belief.Contradicts && !belief.ValidationKey(k) {
				pending = append(pending, semantic.StudyCaseRef{Hypothesis: h, Key: k})
			}
		}
	}
	status, err := view.Reconcile(ctx, pending)
	if err != nil || len(status) != len(pending) {
		t.Fatal(err)
	}
	details, err := view.ExplainPending(ctx, pending)
	if err != nil || len(details) != len(status) {
		t.Fatal(err)
	}
	pinned := original
	pinned.Target, pinned.Source = nil, nil
	matches, err := view.MatchPending(ctx, pinned, pending)
	if err != nil || len(matches) != len(pending) {
		t.Fatal(err)
	}
	linked := 0
	for i, m := range matches {
		if m.Original != pending[i] {
			t.Fatal(m)
		}
		if m.Selected == status[i] {
			continue
		}
		if status[i].State != semantic.StudyCaseUntracked || m.Selected.Hypothesis == m.Original.Hypothesis || m.Selected.Key != m.Original.Key || m.Selected.Verdict != belief.Contradicts {
			t.Fatal(m)
		}
		check, err := view.Reconcile(ctx, []semantic.StudyCaseRef{m.Selected.StudyCaseRef})
		if err != nil || len(check) != 1 || check[0] != m.Selected {
			t.Fatal(m, err)
		}
		linked++
	}
	t.Logf("matched across schemas=%d", linked)
	untracked := 0
	for i, row := range status {
		d := details[i]
		if d.StudyCaseStatus != row || (d.Trace != nil) != (row.State == semantic.StudyCasePresent) {
			t.Fatal(row)
		}
		if tr := d.Trace; tr != nil && (tr.Revision != row.Revision || tr.Witness.Key != row.Key || tr.Witness.Verdict != row.Verdict || tr.Witness.Snapshot != row.Snapshot || tr.Witness.Validation) {
			t.Fatal(row)
		}
		if row.StudyCaseRef != pending[i] || row.Snapshot != decision.Revisions.Snapshot {
			t.Fatal(row)
		}
		var selected *belief.Belief
		for _, b := range []*belief.Belief{left, right} {
			if b.Hypothesis().ID() == row.Hypothesis {
				selected = b
			}
		}
		if selected == nil {
			untracked++
			if row.State != semantic.StudyCaseUntracked || row.Verdict != "" || row.Revision != "" {
				t.Fatal(row)
			}
		} else if verdict, _ := selected.VerdictAt(row.Key); row.State != semantic.StudyCasePresent || row.Verdict != verdict || row.Revision != selected.ID() {
			t.Fatal(row)
		}
	}
	t.Logf("pending=%d untracked=%d", len(status), untracked)
	var cursor semantic.StudyCounterexampleCursor
	var got []semantic.StudyCounterexample
	for {
		page, err := view.Page(ctx, cursor, 1)
		if err != nil || len(page.Cases) > 1 || page.Revisions != decision.Revisions || page.DomainComplete != domain.Complete() || page.TargetHypothesis != left.Hypothesis().ID() || page.SourceHypothesis != right.Hypothesis().ID() {
			t.Fatal(page, err)
		}
		got = append(got, page.Cases...)
		if page.Next == (semantic.StudyCounterexampleCursor{}) {
			break
		}
		if len(page.Cases) != 1 || page.Next.After != page.Cases[0].Key || page.Next.After <= cursor.After || page.Next.StudyID != id {
			t.Fatal("invalid cursor")
		}
		cursor = page.Next
	}
	if !slices.Equal(got, want) || counted.reads != 1 {
		t.Fatal("active cases", len(got), len(want), counted.reads)
	}
	if _, err := view.Page(ctx, semantic.StudyCounterexampleCursor{StudyID: "different", After: "case"}, 1); !errors.Is(err, belief.ErrInvalid) {
		t.Fatal(err)
	}
	if _, err := view.Page(ctx, semantic.StudyCounterexampleCursor{StudyID: id, After: "not-present"}, 1); !errors.Is(err, belief.ErrInvalid) {
		t.Fatal(err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if partial, err := view.Verification(cancelled); !errors.Is(err, context.Canceled) || partial.Pairs != nil {
		t.Fatal(partial, err)
	}
	if p, err := view.Page(cancelled, cursor, 1); !errors.Is(err, context.Canceled) || p.Cases != nil {
		t.Fatal(err)
	}
	t.Logf("selected switch=%t active=%d left=%d right=%d", decision.FollowChallenge, len(got), left.Verification().Discovery.Contradicts, right.Verification().Discovery.Contradicts)
}

func TestAutoExplorePending(t *testing.T) {
	ctx := t.Context()
	var rows []autoRow
	var hold string
	for i := 0; len(rows) < 18 || hold == ""; i++ {
		key := fmt.Sprint(i)
		if belief.ValidationKey(key) {
			hold = key
			continue
		}
		n := len(rows)
		text := "quiet"
		if n < 7 {
			text = "signal"
		}
		rows = append(rows, autoRow{key, text, fmt.Sprintf(`{"a":%t,"b":%t}`, n < 7, n > 0 && n < 7)})
	}
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	initial := append(slices.Clone(rows[:17]), autoRow{hold, "signal", `{}`})
	_, base, advance := autoStreamCoverage(t, db, initial, false)
	q := autoQuery()
	pair, err := q.Run(ctx, db, base, "reader", "start", "p")
	if err != nil {
		t.Fatal(err)
	}
	if verdict, _ := pair.Review.Source.VerdictAt(rows[0].key); verdict != belief.Contradicts {
		t.Fatal(verdict)
	}
	ref := semantic.StudyCaseRef{Hypothesis: pair.Review.Source.Hypothesis().ID(), Key: rows[0].key}
	missing := semantic.StudyCaseRef{Hypothesis: ref.Hypothesis, Key: rows[17].key}
	open := func(step semantic.ExplorationStep) *semantic.StudyCounterexampleView {
		id, err := step.SaveStudyCheckpoint(ctx, db)
		if err != nil {
			t.Fatal(err)
		}
		v, err := semantic.OpenStudyCounterexamples(ctx, db, id)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	root := func(name, doc string) *branch.Branch {
		s := advance([]autoRow{{ref.Key, "signal", doc}})
		h, err := branch.Create(ctx, db, name, "reader", dependency.Input{Snapshot: s})
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	unknown, err := pair.Review.ExploreNext(ctx, db, root("missing", `{"a":true}`), q, "reader", "one", "p")
	if err != nil || len(unknown.Replay.Counterexamples) != 1 {
		t.Fatal(err)
	}
	v := open(unknown)
	plan, err := v.PlanDiscoveryRefresh(ctx, 1)
	if err != nil || len(plan) != 1 || !slices.Equal(plan[0].Cases, []semantic.StudyCaseRef{ref}) || plan[0].Request.Needs[0].Field != "/b" || plan[0].Verdicts.Left != belief.Supports || plan[0].Verdicts.Right != belief.Unknown {
		t.Fatal(plan, err)
	}
	if _, err := v.PlanDiscoveryRefresh(ctx, 0); !errors.Is(err, belief.ErrInvalid) {
		t.Fatal(err)
	}
	got, err := v.Reconcile(ctx, []semantic.StudyCaseRef{ref, missing, ref})
	if err != nil || len(got) != 3 || got[0] != got[2] || got[0].State != semantic.StudyCasePresent || got[0].Verdict != belief.Unknown || got[1].State != semantic.StudyCaseAbsent {
		t.Fatal(got, err)
	}
	if partial, err := v.Reconcile(ctx, []semantic.StudyCaseRef{ref, {Hypothesis: ref.Hypothesis, Key: hold}}); !errors.Is(err, belief.ErrInvalid) || partial != nil {
		t.Fatal("holdout leaked", err)
	}
	supported, err := unknown.ExploreNext(ctx, db, root("known", `{"a":true,"b":true}`), q, "reader", "two", "p")
	if err != nil || len(supported.Replay.Counterexamples) != 0 {
		t.Fatal(err)
	}
	// With no active contradictions, the archived comparison must still
	// describe its text and structured predicates without a sample key.
	clean := open(supported)
	rechecked, err := supported.Replay.ReviewRefresh(ctx, semantic.RefreshSelection{Budget: 1, DiscoveryOnly: true})
	if err != nil || len(rechecked) != 1 || !reflect.DeepEqual(rechecked[0].Request, plan[0].Request) || len(rechecked[0].Outcomes) != 1 || rechecked[0].Outcomes[0].FieldState != semantic.FieldObserved || rechecked[0].Outcomes[0].Verdict != belief.Supports {
		t.Fatal(rechecked, err)
	}
	firstID, err := unknown.SaveStudyCheckpoint(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	lastID, err := supported.SaveStudyCheckpointAfter(ctx, db, firstID)
	if err != nil {
		t.Fatal(err)
	}
	counted := &manifestCounter{Store: db, id: plan[0].Request.Snapshot}
	history, err := semantic.StudyDiscoveryHistory(ctx, counted, lastID, "", 2, 1)
	if counted.reads != 1 {
		t.Fatal("reopened shared evidence", counted.reads)
	}
	if err != nil || len(history) != 2 || len(history[0].Refresh) != 0 || len(history[1].Updates) != 0 || !reflect.DeepEqual(history[1].Refresh, rechecked) {
		t.Fatal("missed resolution without contradiction delta", err)
	}
	if len(history[0].UnknownChanges) != 0 || len(history[1].UnknownChanges) != 1 || history[1].UnknownChanges[0].Before.Right != belief.Unknown || history[1].UnknownChanges[0].After.Right != belief.Supports {
		t.Fatal("missing out-of-band change")
	}
	if remaining, err := clean.PlanDiscoveryRefresh(ctx, 1); err != nil || len(remaining) != 0 {
		t.Fatal(remaining, err)
	}

	shared, err := supported.ExploreNext(ctx, db, root("shared", `{}`), q, "reader", "three", "p")
	if err != nil {
		t.Fatal(err)
	}
	grouped, err := open(shared).PlanDiscoveryRefresh(ctx, 2)
	if err != nil || len(grouped) != 1 || grouped[0].Availability != belief.GapFieldUnavailable || grouped[0].Request.Key != ref.Key || len(grouped[0].Cases) != 2 || len(grouped[0].Request.Needs) != 2 || grouped[0].Cases[0] == grouped[0].Cases[1] {
		t.Fatal(grouped, err)
	}

	// Two missing records, but only one request fits the budget. Both
	// subsequent resolutions must be visible without a contradiction.
	advancePair := func(prev semantic.ExplorationStep, name, doc string) semantic.ExplorationStep {
		s := advance([]autoRow{{ref.Key, "signal", doc}, {rows[1].key, "signal", doc}})
		h, err := branch.Create(ctx, db, name, "reader", dependency.Input{Snapshot: s})
		if err != nil {
			t.Fatal(err)
		}
		step, err := prev.ExploreNext(ctx, db, h, q, "reader", name+"-pair", "p")
		if err != nil {
			t.Fatal(err)
		}
		return step
	}
	gaps := advancePair(shared, "gaps", `{}`)
	queue, err := open(gaps).OpenRefreshQueue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	first, err := queue.Page(ctx, semantic.StudyRefreshCursor{}, 1)
	if err != nil || first.Total != 2 || len(first.Requests) != 1 || len(first.Requests[0].Cases) != 2 || first.Requests[0].Request.Pin == nil {
		t.Fatal(first, err)
	}
	// All readers start on the same cold view. Mutations to pages
	// must not change the cached order, nested needs or source pins.
	cached := open(gaps)
	stopped, stop := context.WithCancel(ctx)
	stop()
	if p, err := cached.RefreshPage(stopped, semantic.StudyRefreshCursor{}, 1); !errors.Is(err, context.Canceled) || p.Requests != nil {
		t.Fatal(p, err)
	}
	const readers = 8
	done := make(chan bool, readers)
	for i := range readers {
		go func() {
			view := cached
			if i%2 == 0 {
				copied := *cached
				view = &copied
			}
			page, err := view.RefreshPage(ctx, semantic.StudyRefreshCursor{}, 1)
			if err != nil || !reflect.DeepEqual(first, page) {
				done <- false
				return
			}
			page.Requests[0].Cases[0].Key = "edited"
			page.Requests[0].Request.Needs[0].Field = "edited"
			page.Requests[0].Request.Pin.Key = "edited"
			done <- true
		}()
	}
	for range readers {
		if !<-done {
			t.Error("concurrent page diverged")
		}
	}
	direct, err := cached.RefreshPage(ctx, semantic.StudyRefreshCursor{}, 1)
	if err != nil || !reflect.DeepEqual(first, direct) {
		t.Fatal(direct, err)
	}
	first.Requests[0].Cases[0].Key = "edited"
	first.Requests[0].Request.Needs[0].Field = "edited"
	first.Requests[0].Request.Pin.Key = "edited"
	again, err := queue.Page(ctx, semantic.StudyRefreshCursor{}, 1)
	if err != nil || again.Requests[0].Cases[0].Key == "edited" || again.Requests[0].Request.Needs[0].Field == "edited" || again.Requests[0].Request.Pin.Key == "edited" {
		t.Fatal("mutable queue", err)
	}
	reopened, err := open(gaps).OpenRefreshQueue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	second, err := reopened.Page(ctx, first.Next, math.MaxInt)
	if err != nil || len(second.Requests) != 1 || second.Next != (semantic.StudyRefreshCursor{}) || second.Requests[0].Request.Key == first.Next.Key {
		t.Fatal(second, err)
	}
	tail, err := cached.RefreshPage(ctx, first.Next, math.MaxInt)
	if err != nil || !reflect.DeepEqual(tail, second) {
		t.Fatal(tail, err)
	}
	if _, err := clean.RefreshPage(ctx, first.Next, 1); !errors.Is(err, belief.ErrInvalid) {
		t.Fatal("wrong study", err)
	}
	bad := first.Next
	bad.Key = "edited"
	if _, err := queue.Page(ctx, bad, 1); !errors.Is(err, belief.ErrInvalid) {
		t.Fatal("invalid boundary", err)
	}
	bad = first.Next
	bad.StudyID = firstID
	if _, err := queue.Page(ctx, bad, 1); !errors.Is(err, belief.ErrInvalid) {
		t.Fatal("wrong checkpoint", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if p, err := queue.Page(cancelled, first.Next, 1); !errors.Is(err, context.Canceled) || p.Requests != nil {
		t.Fatal(p, err)
	}
	resolved := advancePair(gaps, "resolved", `{"a":true,"b":true}`)
	resolvedID, err := resolved.SaveStudyCheckpoint(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	batch, err := semantic.StudyDiscoveryHistory(ctx, db, resolvedID, "", 1, 1)
	if err != nil || len(batch) != 1 || len(batch[0].Refresh) != 1 || len(batch[0].Updates) != 0 || len(batch[0].UnknownChanges) != 2 {
		t.Fatal("lost change outside plan", err)
	}

	// Review only the second request. Mutating live reports and the
	// returned nested need must not change an archived retry.
	replay := resolved.Replay
	replay.FromSnapshot = "edited"
	reviewed, err := replay.ReviewRefreshPage(ctx, cached, first.Next, 1)
	if err != nil || reviewed.Total != 2 || reviewed.Next != (semantic.StudyRefreshCursor{}) || len(reviewed.Reviews) != 1 || len(reviewed.Reviews[0].Outcomes) != 2 || !reflect.DeepEqual(reviewed.Reviews[0].Request, second.Requests[0].Request) {
		t.Fatal(reviewed, err)
	}
	for _, outcome := range reviewed.Reviews[0].Outcomes {
		if outcome.Verdict != belief.Supports || outcome.FieldState != semantic.FieldObserved || outcome.Remaining != nil {
			t.Fatal(outcome)
		}
	}
	reviewed.Reviews[0].Request.Needs[0].Field = "edited"
	reviewed.Reviews[0].Request.Pin.Key = "edited"
	record, err := semantic.OpenStudyCheckpoint(ctx, db, resolvedID)
	if err != nil {
		t.Fatal(err)
	}
	archived, err := semantic.OpenReplayCheckpoint(ctx, db, record.ReplayID, 0)
	if err != nil {
		t.Fatal(err)
	}
	retry, err := archived.ReviewRefreshPage(ctx, cached, first.Next, math.MaxInt)
	if err != nil || len(retry.Reviews) != 1 || !reflect.DeepEqual(retry.Reviews[0].Request, second.Requests[0].Request) {
		t.Fatal(retry, err)
	}
	if p, err := archived.ReviewRefreshPage(ctx, clean, semantic.StudyRefreshCursor{}, 1); !errors.Is(err, belief.ErrInvalid) || p.Reviews != nil {
		t.Fatal("unrelated parent", p, err)
	}
	if p, err := archived.ReviewRefreshPage(ctx, cached, bad, 1); !errors.Is(err, belief.ErrInvalid) || p.Reviews != nil {
		t.Fatal("wrong cursor", p, err)
	}
	if p, err := archived.ReviewRefreshPage(cancelled, cached, first.Next, 1); !errors.Is(err, context.Canceled) || p.Reviews != nil {
		t.Fatal(p, err)
	}

	// The domain stays complete. Only coverage of the requested source
	// changes, so the same missing row requires a different collection action.
	full := advance(nil)
	for _, complete := range []bool{false, true} {
		name := fmt.Sprintf("coverage-%t", complete)
		var sources []evidence.Source
		for _, cut := range full.Cuts() {
			cut.Position = name
			if cut.Name == q.Target {
				cut.Complete = complete
				cut.Refs = slices.DeleteFunc(cut.Refs, func(r evidence.Ref) bool { return r.Key == ref.Key })
			}
			sources = append(sources, evidence.Source{Cut: cut, Reader: db})
		}
		snap, err := full.Advance(ctx, db, sources...)
		if err != nil {
			t.Fatal(err)
		}
		h, err := branch.Create(ctx, db, name, "reader", dependency.Input{Snapshot: snap})
		if err != nil {
			t.Fatal(err)
		}
		step, err := resolved.ExploreNext(ctx, db, h, q, "reader", name+"-study", "p")
		if err != nil {
			t.Fatal(err)
		}
		want := belief.GapRecordUnconfirmed
		if complete {
			want = belief.GapRecordAbsent
		}
		requests, err := open(step).PlanDiscoveryRefresh(ctx, 1)
		if err != nil || len(requests) != 1 || requests[0].Request.Key != ref.Key || requests[0].Request.Pin != nil || requests[0].Availability != want {
			t.Fatal(requests, want, err)
		}
		// A record can arrive without resolving either field. Review the
		// original requests even if a later study selects another pair.
		arrived, err := step.Replay.Recheck(ctx, advance([]autoRow{{ref.Key, "signal", "{}"}}))
		if err != nil {
			t.Fatal(err)
		}
		selection := semantic.RefreshSelection{Budget: 1, DiscoveryOnly: true}
		old, err := arrived.ReviewRefresh(ctx, selection)
		if err != nil || len(old) != 1 || old[0].PreviousAvailability != want || old[0].CurrentPin == nil || len(old[0].Outcomes) != 2 {
			t.Fatal(old, err)
		}
		for _, o := range old[0].Outcomes {
			if o.RemainingAvailability != belief.GapFieldUnavailable || o.Remaining == nil || o.Verdict != belief.Unknown {
				t.Fatal(o)
			}
		}
		fixed, err := arrived.Recheck(ctx, full)
		if err != nil {
			t.Fatal(err)
		}
		done, err := fixed.ReviewRefresh(ctx, selection)
		if err != nil || len(done) != 1 || done[0].PreviousAvailability != belief.GapFieldUnavailable {
			t.Fatal(done, err)
		}
		for _, o := range done[0].Outcomes {
			if o.RemainingAvailability != "" || o.Remaining != nil || o.Verdict != belief.Supports {
				t.Fatal(o)
			}
		}
	}

	page, err := clean.Page(ctx, semantic.StudyCounterexampleCursor{}, 1)
	if err != nil || len(page.Cases) != 0 {
		t.Fatal(page, err)
	}
	defs, err := clean.Predictions()
	if err != nil || defs.Source.Hypothesis != ref.Hypothesis || defs.Target.Condition.Pattern == "" || defs.Source.Condition != defs.Target.Condition || defs.Target.Outcome.Path != "/a" || defs.Source.Outcome.Path != "/b" || !defs.Source.Outcome.Boolean {
		t.Fatal(defs, err)
	}
	defs.Source.Outcome.Path = "/other"
	if again, err := clean.Predictions(); err != nil || again.Source.Outcome.Path != "/b" {
		t.Fatal("mutable definition", err)
	}
	if _, err := (&semantic.StudyCounterexampleView{}).Predictions(); !errors.Is(err, belief.ErrInvalid) {
		t.Fatal(err)
	}
	got, err = open(supported).Reconcile(ctx, []semantic.StudyCaseRef{ref})
	if err != nil || len(got) != 1 || got[0].Verdict != belief.Supports {
		t.Fatal(got, err)
	}
	known, err := open(supported).ExplainPending(ctx, []semantic.StudyCaseRef{ref})
	if err != nil || len(known) != 1 || known[0].Trace == nil || known[0].Trace.Then == nil || known[0].Trace.Then.Observed == nil || known[0].Verdict != belief.Supports {
		t.Fatal(known, err)
	}
	// The older view must still explain the missing field after a later replay.
	old, err := v.ExplainPending(ctx, []semantic.StudyCaseRef{ref, missing, ref})
	if err != nil || len(old) != 3 || old[1].Trace != nil || old[1].State != semantic.StudyCaseAbsent || !reflect.DeepEqual(old[0], old[2]) {
		t.Fatal(old, err)
	}
	tr := old[0].Trace
	if tr == nil || tr.Then == nil || tr.Then.Observed != nil || tr.If.Observed == nil || tr.Witness.Verdict != belief.Unknown || tr.If.Observed == old[2].Trace.If.Observed {
		t.Fatal(tr)
	}
	if partial, err := v.ExplainPending(ctx, []semantic.StudyCaseRef{ref, {Hypothesis: ref.Hypothesis, Key: hold}}); !errors.Is(err, belief.ErrInvalid) || partial != nil {
		t.Fatal("holdout leaked", err)
	}
	back, err := unknown.Replay.ExploreNext(ctx, db, base, q, "reader", "back", "p")
	if err != nil {
		t.Fatal(err)
	}
	got, err = open(back).Reconcile(ctx, []semantic.StudyCaseRef{missing})
	if err != nil || len(got) != 1 || got[0].State != semantic.StudyCaseUnconfirmed || got[0].Verdict != "" {
		t.Fatal(got, err)
	}
	// The same records resolve, become unknown again, then refute both
	// predictions. No intermediate plan or current rank can hide a revision.
	againMissing := advancePair(resolved, "missing-again", `{}`)
	refuted := advancePair(againMissing, "refuted", `{"a":false,"b":false}`)
	series, err := refuted.Replay.RefreshPageHistory(ctx, cached, first.Next, 1, 3)
	if err != nil || len(series) != 3 || !reflect.DeepEqual(series[0], retry) {
		t.Fatal(len(series), err)
	}
	for i, verdict := range []belief.Verdict{belief.Supports, belief.Unknown, belief.Contradicts} {
		p := series[i]
		if p.From != retry.From || len(p.Reviews) != 1 || !reflect.DeepEqual(p.Reviews[0].Request, second.Requests[0].Request) || len(p.Reviews[0].Outcomes) != 2 {
			t.Fatal(p)
		}
		for _, outcome := range p.Reviews[0].Outcomes {
			if outcome.Verdict != verdict || (outcome.Remaining != nil) != (verdict == belief.Unknown) || (outcome.Revision != p.To.Target && outcome.Revision != p.To.Source) {
				t.Fatal(outcome)
			}
		}
	}
	series[0].Reviews[0].Request.Pin.Key = "edited"
	if series[1].Reviews[0].Request.Pin.Key == "edited" {
		t.Fatal("shared pages")
	}
	if out, err := refuted.Replay.RefreshPageHistory(ctx, cached, first.Next, 1, 1); !errors.Is(err, semantic.ErrReplayLimit) || out != nil {
		t.Fatal("partial history", err)
	}
	if out, err := archived.RefreshPageHistory(ctx, cached, bad, 1, 2); !errors.Is(err, belief.ErrInvalid) || out != nil {
		t.Fatal("wrong cursor", err)
	}

}

// Both alternatives cover every new failure. The high-contrast one
// loses one support. With two matches both can advance, but the broader
// alternative retains all prior supports and has the better net score.
func TestAutoExploreFollowable(t *testing.T) {
	for _, matches := range []int{1, 2} {
		t.Run(fmt.Sprint(matches), func(t *testing.T) {
			ctx := t.Context()
			var rows []autoRow
			for i := 0; len(rows) < 18; i++ {
				key := fmt.Sprint(i)
				if belief.ValidationKey(key) {
					continue
				}
				n := len(rows)
				note := "quiet"
				if n < 8 {
					note = "signal"
				}
				sparse := fmt.Sprint(n < 8)
				if n == 2 {
					sparse = "null"
				}
				rows = append(rows, autoRow{key, note, fmt.Sprintf(`{"a":%t,"b":%t,"sparse":%s,"broad":%t}`, n < 8, n > 0 && n < 8, sparse, n < 12)})
			}
			db, root, advance := autoStream(t, rows)
			q := autoQuery()
			q.Schema = semantic.ContextSchema{"notes": {"trigger": {Pattern: "signal"}}, "facts": {"a": {Path: "/a", Boolean: true}, "b": {Path: "/b", Boolean: true}}}
			pair, err := q.Run(ctx, db, root, "reader", "before", "p")
			if err != nil {
				t.Fatal(err)
			}
			changes := []autoRow{
				{rows[0].key, "signal", `{"a":false,"b":false,"sparse":true,"broad":true}`},
				{rows[1].key, "signal", `{"a":false,"b":true,"sparse":true,"broad":true}`},
			}
			cut := advance(changes[:matches])
			head, err := branch.Create(ctx, db, "after", "reader", dependency.Input{Snapshot: cut})
			if err != nil {
				t.Fatal(err)
			}
			q.Schema["facts"]["sparse"] = semantic.Feature{Path: "/sparse", Boolean: true}
			q.Schema["facts"]["broad"] = semantic.Feature{Path: "/broad", Boolean: true}
			step, err := pair.Review.ExploreNext(ctx, db, head, q, "reader", "trial", "p")
			if err != nil {
				t.Fatal(err)
			}
			d, err := step.NextStudy()
			field := step.Competition.Choices[1].With.Rule.Then.Field
			if err != nil || field != "broad" || !d.FollowChallenge || d.NewMatches != matches || d.PriorSupport != (belief.Counts{Supports: 8 - matches}) {
				t.Fatal(field, d, err)
			}
		})
	}
}

// Four new failures leave a below MinDiscovery. The other rule loses
// two supports but still meets the threshold. Holdout hits cannot rescue a.
func TestAutoExploreAnchorBudget(t *testing.T) {
	ctx := t.Context()
	var initial, updates []autoRow
	for i, n, h := 0, 0, 0; n < 12 || h < 3; i++ {
		key := fmt.Sprint(i)
		if belief.ValidationKey(key) {
			initial = append(initial, autoRow{key, "signal", `{"a":true,"b":true,"c":true}`})
			h++
			continue
		}
		note := "quiet"
		if n < 6 {
			note = "signal"
		}
		initial = append(initial, autoRow{key, note, fmt.Sprintf(`{"a":%t,"b":%t,"c":%t}`, n < 6, n > 0 && n < 6, n < 6)})
		if n < 4 {
			updates = append(updates, autoRow{key, note, fmt.Sprintf(`{"a":false,"b":%t,"c":true}`, n > 2)})
		}
		n++
	}
	db, root, advance := autoStream(t, initial)
	q := autoQuery()
	q.Schema = semantic.ContextSchema{"notes": {"trigger": {Pattern: "signal"}}, "facts": {"a": {Path: "/a", Boolean: true}, "b": {Path: "/b", Boolean: true}}}
	pair, err := q.Run(ctx, db, root, "reader", "before", "p")
	if err != nil {
		t.Fatal(err)
	}
	head, err := branch.Create(ctx, db, "after", "reader", dependency.Input{Snapshot: advance(updates)})
	if err != nil {
		t.Fatal(err)
	}
	q.Schema = nil
	q.Vocabulary.Limit = 2
	q.MaxPairs = 4
	step, err := pair.Review.ExploreNext(ctx, db, head, q, "reader", "trial", "p")
	if err != nil {
		t.Fatal(err)
	}
	d, err := step.NextStudy()
	a, b := step.Competition.Choices[0].With.Rule, step.Competition.Choices[1].With.Rule
	if err != nil || step.Mode != semantic.ChallengedPrediction || a.Then.Field != "b" || b.Then.Field != "/c" || !d.FollowChallenge || d.NewMatches != 2 || d.PriorSupport != (belief.Counts{Supports: 3}) {
		t.Fatal(step.Mode, a, b, d, err)
	}

	// Both pass the cheap check. The more frequently challenged side
	// now has three supports, but its control outcomes are missing.
	var controls []autoRow
	for _, r := range initial {
		if r.key == updates[3].key {
			controls = append(controls, r)
		}
		if r.text == "quiet" {
			controls = append(controls, autoRow{r.key, r.text, `{"b":false,"c":false}`})
		}
	}
	sparse, err := branch.Create(ctx, db, "sparse", "reader", dependency.Input{Snapshot: advance(controls)})
	if err != nil {
		t.Fatal(err)
	}
	next, err := pair.Review.ExploreNext(ctx, db, sparse, q, "reader", "sparse-trial", "p")
	if err != nil {
		t.Fatal(err)
	}
	decision, err := next.NextStudy()
	if err != nil || next.Mode != semantic.ChallengedPrediction || next.Competition.Choices[0].With.Rule.Then.Field != "b" || next.Competition.Choices[1].With.Rule.Then.Field != "/c" || !decision.FollowChallenge || decision.NewMatches != 2 || decision.PriorSupport != d.PriorSupport {
		t.Fatal(next.Mode, decision, err)
	}
	q.ReuseExact = true
	retry, err := pair.Review.ExploreNext(ctx, db, sparse, q, "reader", "sparse-trial", "p")
	if err != nil {
		t.Fatal(err)
	}
	checkResume(t, retry, next)
}

func checkFocusArchive(t *testing.T, db branch.Store, step semantic.ExplorationStep, want [2]semantic.FocusAttempt) {
	t.Helper()
	ctx := t.Context()
	defs, err := step.Competition.Review.Predictions()
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range want {
		if a.NewMatches == 0 {
			if a.Challenger != (semantic.StudyPrediction{}) || a.MinContrast != 0 {
				t.Fatal(a)
			}
			continue
		}
		if a.Challenger.Hypothesis == "" || a.MinContrast <= 0 || a.Selected && a.Challenger != defs.Source {
			t.Fatal(a, defs.Source)
		}
		gain := max(0, a.NewMatches-a.PriorSupport.Contradicts-a.PriorSupport.Unknown)
		if a.Score != a.MinContrast*float64(gain)/float64(gain+a.Challenger.Policy.MinDiscovery) {
			t.Fatal(a)
		}
	}
	step.Competition.FocusAttempts = [2]semantic.FocusAttempt{}
	decision, err := step.NextStudy()
	if err != nil || decision.FocusAttempts != want {
		t.Fatal(decision, err)
	}
	id, err := step.SaveStudyCheckpoint(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	reader := replayReader{Reader: db, t: t}
	results, err := semantic.VerifyStudyCandidates(ctx, reader, id)
	if err != nil {
		t.Fatal(err)
	}
	seen := 0
	for i, a := range want {
		if a.Challenger.Hypothesis == "" {
			continue
		}
		if seen >= len(results) {
			t.Fatal("missing preview", i)
		}
		row := results[seen]
		if row.Attempt != i || row.Selected != a.Selected || row.Hypothesis != a.Challenger.Hypothesis || row.Snapshot != decision.Revisions.Snapshot || row.Selected && row.Verification != step.Competition.Review.Source.Verification() {
			t.Fatal(row)
		}
		contrast, err := semantic.StudyCandidateContrast(ctx, reader, id, i)
		if err != nil || contrast.ReferenceRevision != a.ReferenceRevision || contrast.Candidate.With.Hypothesis.ID() != row.Hypothesis || min(contrast.Reference.Difference(), contrast.Candidate.Difference()) != a.MinContrast {
			t.Fatal(contrast, err)
		}
		if row.Selected && !reflect.DeepEqual([2]belief.Association{contrast.Reference, contrast.Candidate}, step.Competition.Choices) {
			t.Fatal("recount differs from live ranking", contrast, step.Competition.Choices)
		}
		controls, err := semantic.StudyCandidateControls(ctx, reader, id, i, 1)
		if err != nil || !reflect.DeepEqual(controls.Contrast, contrast) {
			t.Fatal("control recount", err)
		}
		var refHits, refMisses, hits, misses, total int
		for _, g := range controls.Groups {
			if g.Count < 1 || len(g.Samples) != 1 {
				t.Fatal(g)
			}
			sample := g.Samples[0]
			key := sample.Trigger.Key
			if belief.ValidationKey(key) || sample.Trigger.Source != a.Challenger.Rule.If.Source || g.MissingRecord != (sample.Outcome.Seq == 0) || !g.MissingRecord && (sample.Outcome.Key != key || sample.Outcome.Source != a.Challenger.Rule.Then.Source) {
				t.Fatal(g)
			}
			total += g.Count
			if g.Reference == semantic.ControlHit {
				refHits += g.Count
			}
			if g.Reference == semantic.ControlMiss {
				refMisses += g.Count
			}
			if g.Candidate == semantic.ControlHit {
				hits += g.Count
			}
			if g.Candidate == semantic.ControlMiss {
				misses += g.Count
			}
		}
		if total != row.Verification.Discovery.Outside || hits != contrast.Candidate.Without.Support || misses != contrast.Candidate.WithoutMisses || refHits != contrast.Reference.Without.Support || refMisses != contrast.Reference.WithoutMisses {
			t.Fatal(controls, row)
		}
		if controls.ReferenceSensitivity.Unknown != total-refHits-refMisses || controls.CandidateSensitivity.Unknown != total-hits-misses {
			t.Fatal("sensitivity used samples or unrelated missing outcomes", controls)
		}
		for _, item := range []struct {
			a belief.Association
			s belief.ControlSensitivity
		}{{contrast.Reference, controls.ReferenceSensitivity}, {contrast.Candidate, controls.CandidateSensitivity}} {
			if item.s.MinDifference > item.a.Difference() || item.s.MaxDifference < item.a.Difference() || (item.s.HitsToNeutralize > 0) != (item.s.MinDifference <= 0) {
				t.Fatal(item)
			}
		}
		t.Logf("sensitivity selected=%t reference=%+v candidate=%+v", row.Selected, controls.ReferenceSensitivity, controls.CandidateSensitivity)
		t.Logf("controls selected=%t groups=%d outside=%d unknown=%d", row.Selected, len(controls.Groups), total, total-hits-misses)
		observed := contrast.Candidate
		if observed.With.Support != row.Verification.Discovery.Supports || observed.WithMisses != row.Verification.Discovery.Contradicts {
			t.Fatal(contrast, row)
		}
		t.Logf("contrast selected=%t trigger=%d/%d control=%d/%d unobserved=%d", row.Selected, observed.With.Support, observed.With.Support+observed.WithMisses, observed.Without.Support, observed.Without.Support+observed.WithoutMisses, observed.Unobserved)
		impact, err := semantic.StudyCandidateImpact(ctx, reader, id, i, 1)
		if err != nil || impact.FromSnapshot != step.Replay.FromSnapshot || impact.Snapshot != row.Snapshot || impact.NewFailures.Supports != a.NewMatches || impact.PriorSupport != a.PriorSupport || len(impact.Samples) == 0 {
			t.Fatal(impact, a, err)
		}
		t.Logf("impact selected=%t new=%+v prior=%+v", row.Selected, impact.NewFailures, impact.PriorSupport)
		gaps, err := semantic.StudyCandidateGaps(ctx, reader, id, i, 1)
		if err != nil {
			t.Fatal(err)
		}
		unknown := 0
		for _, g := range gaps {
			unknown += g.Count
			if len(g.Keys) != 1 || g.Count < 1 || belief.ValidationKey(g.Keys[0]) {
				t.Fatal(g)
			}
			pin, err := semantic.StudyCandidateEvidence(ctx, reader, id, i, g.Keys)
			if err != nil || len(pin) != 1 || pin[0].Reference.Verdict != g.Reference || pin[0].Candidate.Verdict != belief.Unknown || (len(pin[0].Candidate.Missing) > 0) != g.MissingRecord {
				t.Fatal(g, err)
			}
		}
		if unknown != row.Verification.Discovery.Unknown {
			t.Fatal(gaps, row.Verification)
		}
		t.Logf("candidate gaps selected=%t groups=%d unknown=%d", row.Selected, len(gaps), unknown)
		cases, err := semantic.StudyCandidateCases(ctx, reader, id, i, 1)
		if err != nil {
			t.Fatal(err)
		}
		counts := row.Counterexamples
		wantCases := map[belief.VerdictPair]int{
			{Left: belief.Contradicts, Right: belief.Contradicts}: counts.Discovery.Contradicts,
			{Left: belief.Contradicts, Right: belief.Supports}:    counts.Discovery.Supports,
			{Left: belief.Contradicts, Right: belief.Unknown}:     counts.Discovery.Unknown,
			{Left: belief.Contradicts, Right: belief.Outside}:     counts.Discovery.Outside,
			{Left: belief.Supports, Right: belief.Contradicts}:    counts.DiscoveryOrigins.FromSupport,
			{Left: belief.Unknown, Right: belief.Contradicts}:     counts.DiscoveryOrigins.FromUnknown,
			{Left: belief.Outside, Right: belief.Contradicts}:     counts.DiscoveryOrigins.FromOutside,
		}
		keys := make([]string, len(cases))
		for j, sample := range cases {
			keys[j] = sample.Key
		}
		evidenceRows, err := semantic.StudyCandidateEvidence(ctx, reader, id, i, keys)
		if err != nil || len(evidenceRows) != len(keys) {
			t.Fatal(err)
		}
		for j, w := range evidenceRows {
			if w.Reference.Key != keys[j] || w.Candidate.Key != keys[j] || w.Reference.Snapshot != row.Snapshot || w.Candidate.Snapshot != row.Snapshot || w.Reference.Validation || w.Candidate.Validation || w.Reference.Verdict != cases[j].Verdicts.Left || w.Candidate.Verdict != cases[j].Verdicts.Right {
				t.Fatal(w)
			}
			if row.Selected {
				orig, _ := step.Competition.Review.Target.Explain(keys[j])
				checked, _ := step.Competition.Review.Source.Explain(keys[j])
				if !reflect.DeepEqual(w.Reference, orig) || !reflect.DeepEqual(w.Candidate, checked) {
					t.Fatal(w)
				}
			}
		}
		var last string
		for _, sample := range cases {
			if belief.ValidationKey(sample.Key) || sample.Key <= last || wantCases[sample.Verdicts] <= 0 {
				t.Fatal(sample)
			}
			if row.Selected {
				left, _ := step.Competition.Review.Target.VerdictAt(sample.Key)
				right, _ := step.Competition.Review.Source.VerdictAt(sample.Key)
				if sample.Verdicts != (belief.VerdictPair{Left: left, Right: right}) {
					t.Fatal(sample)
				}
			}
			delete(wantCases, sample.Verdicts)
			last = sample.Key
		}
		for _, n := range wantCases {
			if n != 0 {
				t.Fatal("missing transition", wantCases)
			}
		}
		t.Logf("sampled selected=%t pairs=%d", row.Selected, len(cases))
		audit := row.Counterexamples
		if audit.Prior != a.ReferenceRevision || audit.Candidate != "" ||
			audit.Discovery.Contradicts+audit.IntroducedDiscovery != row.Verification.Discovery.Contradicts ||
			audit.Validation.Contradicts+audit.IntroducedValidation != row.Verification.Validation.Contradicts ||
			audit.Discovery.Supports < a.NewMatches {
			t.Fatal(audit, row)
		}
		if row.Selected {
			published, err := belief.AuditCounterexamples(ctx, step.Competition.Review.Target, step.Competition.Review.Source)
			if err != nil {
				t.Fatal(err)
			}
			published.Prior, published.Candidate = a.ReferenceRevision, ""
			if published != audit {
				t.Fatal(published, audit)
			}
		}
		d, v := audit.DiscoveryOrigins, audit.ValidationOrigins
		// A focused challenger has exactly the same trigger. It cannot
		// contradict an outside case or lose more supports than reported.
		if d.FromSupport != a.PriorSupport.Contradicts || d.FromOutside != 0 || v.FromOutside != 0 ||
			d.FromSupport+d.FromUnknown != audit.IntroducedDiscovery ||
			v.FromSupport+v.FromUnknown != audit.IntroducedValidation {
			t.Fatal(audit, a)
		}
		t.Logf("introduced selected=%t discovery=%+v validation=%+v", row.Selected, d, v)
		t.Logf("prior failures selected=%t discovery=%+v introduced=%d validation=%+v introduced=%d", row.Selected, audit.Discovery, audit.IntroducedDiscovery, audit.Validation, audit.IntroducedValidation)
		t.Logf("candidate selected=%t verified=%+v", row.Selected, row.Verification)
		seen++
	}
	if seen != len(results) {
		t.Fatal(results)
	}
	reader.missing = decision.Revisions.Snapshot
	if partial, err := semantic.VerifyStudyCandidates(ctx, reader, id); err == nil || partial != nil {
		t.Fatal("missing evidence", err)
	}
	history, err := semantic.StudyHistory(ctx, db, id, "", 1)
	if err != nil || len(history) != 1 || history[0].Decision != decision {
		t.Fatal(history, err)
	}
	history[0].Decision.FocusAttempts[0].NewMatches++
	again, err := semantic.OpenStudyCheckpoint(ctx, db, id)
	if err != nil || again.Decision != decision {
		t.Fatal(again, err)
	}
	if _, err := semantic.StudyDiscoveryHistory(ctx, db, id, "", 1, 1); err != nil {
		t.Fatal(err)
	}
}

// A has three new failures, B has two. Vary the challenger's coverage
// without changing either reference or the two-field vocabulary budget.
func TestAutoExploreDiagnosticRetry(t *testing.T) {
	for _, tc := range []struct {
		name      string
		covers    func(int) bool
		reference string
		follow    bool
		matches   int
		prior     belief.Counts
	}{
		{"only second advances", func(n int) bool { return n < 8 }, "b", true, 2, belief.Counts{Supports: 6}},
		{"both diagnostic", func(n int) bool { return n < 8 && n != 2 && n != 3 }, "a", false, 2, belief.Counts{Supports: 4, Contradicts: 4}},
		{"second gains two vs one", func(n int) bool { return n < 8 || n == 9 }, "b", true, 2, belief.Counts{Supports: 6}},
		{"first gains three", func(n int) bool { return n < 11 }, "a", true, 3, belief.Counts{Supports: 8}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			var initial, updates []autoRow
			for i, n := 0, 0; n < 20; i++ {
				key := fmt.Sprint(i)
				if belief.ValidationKey(key) {
					continue
				}
				note := "quiet"
				if n < 11 {
					note = "signal"
				}
				c := tc.covers(n)
				initial = append(initial, autoRow{key, note, fmt.Sprintf(`{"a":%t,"b":%t,"c":%t}`, n < 11, n < 8, c)})
				if n < 2 || n == 8 {
					updates = append(updates, autoRow{key, note, fmt.Sprintf(`{"a":false,"b":false,"c":%t}`, c)})
				}
				n++
			}
			db, root, advance := autoStream(t, initial)
			q := autoQuery()
			q.Schema = semantic.ContextSchema{"notes": {"trigger": {Pattern: "signal"}}, "facts": {"a": {Path: "/a", Boolean: true}, "b": {Path: "/b", Boolean: true}}}
			pair, err := q.Run(ctx, db, root, "reader", "before", "p")
			if err != nil {
				t.Fatal(err)
			}
			head, err := branch.Create(ctx, db, "after", "reader", dependency.Input{Snapshot: advance(updates)})
			if err != nil {
				t.Fatal(err)
			}
			q.Schema = nil
			q.Vocabulary.Limit = 2
			q.MaxPairs = 2
			step, err := pair.Review.ExploreNext(ctx, db, head, q, "reader", "trial", "p")
			if err != nil {
				t.Fatal(err)
			}
			d, err := step.NextStudy()
			if err != nil || step.Mode != semantic.ChallengedPrediction || step.Competition.Choices[0].With.Rule.Then.Field != tc.reference || d.FollowChallenge != tc.follow || d.NewMatches != tc.matches || d.PriorSupport != tc.prior {
				t.Fatal(step.Mode, step.Competition.Choices[0].With.Rule, d, err)
			}
			first, second := step.Competition.FocusAttempts[0], step.Competition.FocusAttempts[1]
			if !first.Evaluated || first.NewFailures != 3 || second.NewFailures != 2 || first.Selected != (tc.reference == "a") || second.Selected != (tc.reference == "b") || second.Evaluated != (tc.matches != 3) || second.Ceiling != float64(6)/11*2/5 || second.Score > second.Ceiling {
				t.Fatal(first, second)
			}
			checkFocusArchive(t, db, step, step.Competition.FocusAttempts)
			q.ReuseExact = true
			again, err := pair.Review.ExploreNext(ctx, db, head, q, "reader", "trial", "p")
			if err != nil {
				t.Fatal(err)
			}
			checkResume(t, again, step)
		})
	}
}

// One free schema slot. The tempting field matches both new failures
// but drops two old supports. The other matches one and keeps all six.
func TestAutoExploreFocusedBudget(t *testing.T) {
	ctx := t.Context()
	// Both decoys tie stable on net gain. Even with one control
	// miss, the second decoy hits 9/10 controls versus 8/9 triggers.
	// The last trigger is known even though both original outcomes
	// are absent. It cannot explain away the decoy's observed miss.
	var rows []autoRow
	for i := 0; len(rows) < 19; i++ {
		key := fmt.Sprint(i)
		if belief.ValidationKey(key) {
			continue
		}
		n := len(rows)
		if n == 18 {
			rows = append(rows, autoRow{key, "signal", `{"common":true}`})
			continue
		}
		note := "quiet"
		if n < 8 {
			note = "signal"
		}
		sparse := fmt.Sprint(n < 8)
		if n == 2 || n == 3 {
			sparse = "null"
		}
		rows = append(rows, autoRow{key, note, fmt.Sprintf(`{"a":%t,"b":%t,"sparse":%s,"stable":%t,"decoy":%t,"common":%t}`, n < 8, n > 0 && n < 8, sparse, n < 8 && n != 1, n != 2, n != 2 && n != 8)})
	}
	db, root, advance := autoStream(t, rows)
	q := autoQuery()
	q.Schema = semantic.ContextSchema{"notes": {"trigger": {Pattern: "signal"}}, "facts": {"a": {Path: "/a", Boolean: true}, "b": {Path: "/b", Boolean: true}}}
	pair, err := q.Run(ctx, db, root, "reader", "before", "p")
	if err != nil {
		t.Fatal(err)
	}
	cut := advance([]autoRow{{rows[0].key, "signal", `{"a":false,"b":false,"sparse":true,"stable":true,"decoy":true,"common":true}`}, {rows[1].key, "signal", `{"a":false,"b":true,"sparse":true,"stable":false,"decoy":true,"common":true}`}})
	head, err := branch.Create(ctx, db, "after", "reader", dependency.Input{Snapshot: cut})
	if err != nil {
		t.Fatal(err)
	}
	q.Schema = nil
	q.Vocabulary.Limit = 2
	q.MaxPairs = 2
	step, err := pair.Review.ExploreNext(ctx, db, head, q, "reader", "trial", "p")
	if err != nil {
		t.Fatal(err)
	}
	d, err := step.NextStudy()
	field := step.Competition.Choices[1].With.Rule.Then.Field
	if err != nil || field != "/stable" || !d.FollowChallenge || d.NewMatches != 1 || d.PriorSupport != (belief.Counts{Supports: 6}) {
		t.Fatal(field, d, err)
	}

	// Compare the extended cut to the same original pair. Both fields
	// now qualify. Sparse matches three failures but loses two supports,
	// while stable matches two failures and keeps all five supports.
	extended := advance([]autoRow{{rows[4].key, "signal", `{"a":false,"b":true,"sparse":true,"stable":true,"decoy":true,"common":true}`}})
	more, err := branch.Create(ctx, db, "extended", "reader", dependency.Input{Snapshot: extended})
	if err != nil {
		t.Fatal(err)
	}
	next, err := pair.Review.ExploreNext(ctx, db, more, q, "reader", "extended-trial", "p")
	if err != nil {
		t.Fatal(err)
	}
	decision, err := next.NextStudy()
	chosen := next.Competition.Choices[1].With.Rule.Then.Field
	if err != nil || chosen != "/stable" || !decision.FollowChallenge || decision.NewMatches != 2 || decision.PriorSupport != (belief.Counts{Supports: 5}) {
		t.Fatal(chosen, decision, err)
	}

	// The old schema names /a after a different field's future path.
	// Both old aliases must survive definition-based exclusion, without
	// displacing the newly discovered /stable predicate.
	custom := autoQuery()
	custom.Schema = semantic.ContextSchema{
		"notes": {"trigger": {Pattern: "signal"}},
		"facts": {"/stable": {Path: "/a", Boolean: true}, "#/stable": {Path: "/b", Boolean: true}},
	}
	aliased, err := custom.Run(ctx, db, root, "reader", "custom", "p")
	if err != nil {
		t.Fatal(err)
	}
	recovered, err := aliased.Review.ExploreNext(ctx, db, more, q, "reader", "custom-trial", "p")
	if err != nil {
		t.Fatal(err)
	}
	id, err := recovered.SaveStudyCheckpoint(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	view, err := semantic.OpenStudyCounterexamples(ctx, db, id)
	if err != nil {
		t.Fatal(err)
	}
	defs, err := view.Predictions()
	if err != nil || defs.Target.Outcome.Path != "/a" || defs.Target.Rule.Then.Field != "/stable" || defs.Source.Outcome.Path != "/stable" || defs.Source.Rule.Then.Field != "##/stable" {
		t.Fatal(defs, err)
	}
}

// An archived alias forces /z to be named #/z. It must not jump
// ahead of an equally supported /c in either selection stage.
func TestAutoExploreAliasTie(t *testing.T) {
	ctx := t.Context()
	// The frequent field has identical net gain but also fires on
	// half the controls. It must not displace the stronger contrast.
	var rows []autoRow
	for i := 0; len(rows) < 20; i++ {
		key := fmt.Sprint(i)
		if belief.ValidationKey(key) {
			continue
		}
		n := len(rows)
		// Thin and c tie on gain and contrast (8/8 - 2/8 vs 9/12 - 0/8).
		// Thin has more global hits, but fewer joint hits. The four extra
		// triggers have no reference outcome and are not prior supports.
		if n >= 16 {
			rows = append(rows, autoRow{key, "signal", fmt.Sprintf(`{"c":%t,"z":%t}`, n == 16, n == 16)})
			continue
		}
		note := "quiet"
		if n < 8 {
			note = "signal"
		}
		rows = append(rows, autoRow{key, note, fmt.Sprintf(`{"a":%t,"b":%t,"c":%t,"z":%t,"frequent":%t,"thin":%t}`, n < 8, n > 0 && n < 8, n < 8, n < 8, n < 12, n < 10)})
	}
	db, root, advance := autoStream(t, rows)
	q := autoQuery()
	q.Schema = semantic.ContextSchema{"notes": {"trigger": {Pattern: "signal"}}, "facts": {"/z": {Path: "/a", Boolean: true}, "other": {Path: "/b", Boolean: true}}}
	pair, err := q.Run(ctx, db, root, "reader", "original", "p")
	if err != nil {
		t.Fatal(err)
	}
	cut := advance([]autoRow{{rows[0].key, "signal", `{"a":false,"b":false,"c":true,"z":true,"frequent":true,"thin":true}`}})
	head, err := branch.Create(ctx, db, "changed", "reader", dependency.Input{Snapshot: cut})
	if err != nil {
		t.Fatal(err)
	}
	q.Schema = nil
	for _, limit := range []int{2, 3, 4, 5} {
		q.Vocabulary.Limit = limit
		step, err := pair.Review.ExploreNext(ctx, db, head, q, "reader", fmt.Sprintf("tie-%d", limit), "p")
		if err != nil {
			t.Fatal(err)
		}
		choices := step.Competition.Choices
		if choices[0].With.Rule.Then.Field != "/z" || choices[1].With.Rule.Then.Field != "/c" {
			t.Errorf("limit %d selected %q and %q", limit, choices[0].With.Rule.Then.Field, choices[1].With.Rule.Then.Field)
		}
	}
}

// Frequent fields can be incapable of filling both contrast cohorts.
// Missing discovery rows and extra holdout observations must not rescue them.
func TestAutoExploreCohortBudget(t *testing.T) {
	for _, mode := range []string{"text", "boolean", "array"} {
		t.Run(mode, func(t *testing.T) {
			var rows []autoRow
			for i, n, h := 0, 0, 0; n < 16 || h < 5; i++ {
				key := fmt.Sprint(i)
				if belief.ValidationKey(key) {
					h++
					rows = append(rows, autoRow{key, ".", `{"a":false,"b":false,"sparse":false,"paths":[]}`})
					continue
				}
				note := "."
				if n < 8 {
					note = "signal"
				}
				if mode == "text" && n < 14 {
					note += " frequent common"
				}
				extra := ""
				if mode == "boolean" && n < 9 {
					extra = fmt.Sprintf(`,"sparse":%t`, n < 8)
				}
				if mode == "array" {
					extra = `,"paths":[null]`
					if n < 8 {
						extra = `,"paths":["x.go",null]`
					} else if n == 8 {
						extra = `,"paths":[]`
					}
				}
				rows = append(rows, autoRow{key, note, fmt.Sprintf(`{"a":%t,"b":%t%s}`, n < 7, n < 6, extra)})
				n++
			}
			db, root, _ := autoFixture(t, rows, len(rows))
			q := autoQuery()
			q.Policy.MinDiscovery = 5
			q.Vocabulary.Limit = 2
			q.MaxPairs = 2
			pair, err := q.Run(t.Context(), db, root, "reader", "trial", "p")
			if err != nil || pair.Disagreements != 1 || pair.Choices[0].With.Rule.If.Field != "signal" || pair.Choices[1].With.Rule.Then.Field != "/b" {
				t.Fatal(pair.Choices, err)
			}
		})
	}
}

// Two globally common terms describe one opposed row, even when repeated.
// A rarer term spans two different changed cases and must get a trial.
func TestAutoExploreRecurringSplit(t *testing.T) {
	ctx := t.Context()
	var rows []autoRow
	for i := 0; len(rows) < 18; i++ {
		key := fmt.Sprint(i)
		if belief.ValidationKey(key) {
			continue
		}
		match := len(rows) < 7
		note := "common routine common routine common routine"
		if match {
			note = "signal"
		}
		rows = append(rows, autoRow{key, note, fmt.Sprintf(`{"a":%t,"b":%t}`, match, match)})
	}
	db, root, advance := autoStream(t, rows)
	var updates []autoRow
	for _, i := range []int{0, 1, 12} {
		r := rows[i]
		r.doc = `{"a":true,"b":false}`
		updates = append(updates, r)
	}
	head, err := branch.Create(ctx, db, "current", "reader", dependency.Input{Snapshot: advance(updates)})
	if err != nil {
		t.Fatal(err)
	}
	q := autoQuery()
	q.Since = root.Snapshot()
	q.Vocabulary.Limit = 2
	q.MaxPairs = 4
	out, err := q.Run(ctx, db, head, "reader", "trial", "prediction")
	if err != nil || out.NewDisagreements != 2 || out.Origins.Split != 2 || out.Choices[0].With.Rule.If.Field != "signal" {
		t.Fatal(out.Choices, out.Origins, err)
	}
}

func TestAutoExploreGapChange(t *testing.T) {
	ctx := t.Context()
	var rows, updates []autoRow
	for i := 0; len(rows) < 20; i++ {
		k := fmt.Sprint(i)
		if belief.ValidationKey(k) {
			continue
		}
		n := len(rows)
		if n < 2 {
			rows = append(rows, autoRow{k, "{}", "{}"})
			updates = append(updates, autoRow{k, `{"text":"signal"}`, "{}"})
			continue
		}
		text := "quiet"
		if n < 10 {
			text = "signal"
		}
		rows = append(rows, autoRow{k, fmt.Sprintf(`{"text":%q}`, text), fmt.Sprintf(`{"a":%t,"b":%t}`, n < 10, n < 9)})
	}
	db, root, advance := autoStream(t, rows)
	q := autoQuery()
	q.JSONText = true
	pair, err := q.Run(ctx, db, root, "reader", "start", "p")
	if err != nil {
		t.Fatal(err)
	}
	head, err := branch.Create(ctx, db, "current", "reader", dependency.Input{Snapshot: advance(updates)})
	if err != nil {
		t.Fatal(err)
	}
	step, err := pair.Review.ExploreNext(ctx, db, head, q, "reader", "next", "p")
	if err != nil {
		t.Fatal(err)
	}
	id, err := step.SaveStudyCheckpoint(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	h, err := semantic.StudyDiscoveryHistory(ctx, db, id, "", 1, 1)
	if err != nil || len(h) != 1 || len(h[0].Refresh) != 1 || len(h[0].UnknownChanges)+len(h[0].Updates) != 0 {
		t.Fatal(h, err)
	}
	for i, changes := range [][]belief.GapChange{h[0].TargetGaps, h[0].SourceGaps} {
		if len(changes) != 2 {
			t.Fatal(changes)
		}
		r := pair.Choices[i].With.Rule
		for _, change := range changes {
			if change.Before != (belief.GapField{Source: r.If.Source, Field: r.If.Field}) || change.After != (belief.GapField{Source: r.Then.Source, Field: r.Then.Field}) {
				t.Fatal(change)
			}
		}
	}
}

// Cross-check the planner against the complete set of inferred discovery
// associations. Keep the real-data harness independent of repository labels.
func checkControlChallenge(t *testing.T, db branch.Store, cut *evidence.Snapshot, head *branch.Branch, q semantic.Exploration) {
	t.Helper()
	ctx := t.Context()
	x, _, err := semantic.OpenExperiment(ctx, db, head, "prediction")
	if err != nil {
		t.Fatal(err)
	}
	m, err := x.Schema.Miner()
	if err != nil {
		t.Fatal(err)
	}
	plan, err := m.PlanControlChallenge(ctx, cut, q.Domain, q.Target, q.Policy.MinDiscovery, q.MaxPairs, q.Samples)
	if err != nil {
		t.Fatal(err)
	}
	checkControlRecovery(t, db, cut, q, m, plan)
	controls := map[string]int{}
	rows, err := m.ObserveAlignedContrasts(ctx, cut, q.Domain, q.Target, q.Policy.MinDiscovery, q.MaxPairs, func(key string, left, right map[string]string) {
		if belief.ValidationKey(key) {
			t.Fatal("holdout")
		}
		for field, value := range left {
			if value == "false" {
				controls[field]++
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	vulnerable, best := 0, 0
	var chosen belief.Association
	for _, a := range rows {
		unknown := controls[a.With.Rule.If.Field] - a.Without.Support - a.WithoutMisses
		for k := 1; k <= unknown; k++ {
			trial := a
			trial.Without.Support += k
			if trial.Difference() <= 0 {
				vulnerable++
				if best == 0 || k < best {
					best, chosen = k, a
				}
				break
			}
		}
	}
	t.Logf("control plan associations=%d vulnerable=%d fewest=%d", len(rows), vulnerable, best)
	if best == 0 {
		if plan != nil {
			t.Fatal(plan)
		}
		return
	}
	if plan == nil || plan.Sensitivity.HitsToNeutralize != best || !reflect.DeepEqual(plan.Association, chosen) || len(plan.Requests) != min(q.Samples, best) {
		t.Fatal(plan, best)
	}
	for _, check := range plan.Requests {
		if belief.ValidationKey(check.Trigger.Key) {
			t.Fatal(check)
		}
		for _, pin := range []evidence.Ref{check.Trigger, check.Outcome} {
			if pin.Seq == 0 {
				continue
			}
			data, err := cut.Resolve(pin)
			if err != nil {
				t.Fatal(err)
			}
			attrs, err := m.Decode(pin.Source, data)
			if err != nil {
				t.Fatal(err)
			}
			if pin.Source == q.Domain && attrs[chosen.With.Rule.If.Field] != "false" {
				t.Fatal(check)
			}
			if _, known := attrs[chosen.With.Rule.Then.Field]; pin.Source == q.Target && known {
				t.Fatal(check)
			}
		}
	}
}

// Replay delayed delivery without fabricating values. The vocabulary is
// held fixed. This checks recovery, not prospective prediction quality.
func checkControlRecovery(t *testing.T, db branch.Store, cut *evidence.Snapshot, q semantic.Exploration, m belief.Miner, expected *belief.ControlChallenge) {
	t.Helper()
	ctx := t.Context()
	var sources []evidence.Source
	n := 0
	for _, c := range cut.Cuts() {
		if c.Name == q.Target {
			c.Complete = false
			c.Refs = slices.DeleteFunc(c.Refs, func(ref evidence.Ref) bool {
				if belief.ValidationKey(ref.Key) {
					return false
				}
				n++
				return n%4 == 0
			})
		}
		sources = append(sources, evidence.Source{Cut: c})
	}
	partial, err := cut.Advance(ctx, db, sources...)
	if err != nil {
		t.Fatal(err)
	}
	review, err := m.ReviewControlChallenge(ctx, partial, cut, q.Domain, q.Target, q.Policy.MinDiscovery, q.MaxPairs, q.Samples)
	if err != nil || !reflect.DeepEqual(review.Next, expected) || review.FromSnapshot != partial.ID() || review.Snapshot != cut.ID() {
		t.Fatal("control replanning", err)
	}
	if review.Previous == nil {
		if len(review.Results) != 0 || review.Retained != nil || review.Assessment != nil || review.RequestedOnly != nil || review.WithoutResolved != nil {
			t.Fatal(review)
		}
		return
	}
	if len(review.Results) != len(review.Previous.Requests) {
		t.Fatal(review)
	}
	statuses := map[belief.ControlStatus]int{}
	for i, row := range review.Results {
		if row.Request != review.Previous.Requests[i] || belief.ValidationKey(row.Request.Trigger.Key) || row.Current.Trigger != row.Request.Trigger || row.Current.Outcome.Key != row.Request.Trigger.Key {
			t.Fatal(row)
		}
		payload, err := cut.Resolve(row.Current.Outcome)
		if err != nil {
			t.Fatal(err)
		}
		attrs, err := m.Decode(q.Target, payload)
		if err != nil {
			t.Fatal(err)
		}
		want := belief.ControlPending
		switch attrs[review.Previous.Association.With.Rule.Then.Field] {
		case "true":
			want = belief.ControlHit
		case "false":
			want = belief.ControlMiss
		}
		if row.Status != want {
			t.Fatal(row, want)
		}
		statuses[row.Status]++
	}
	old := review.Previous.Association
	projected := review.RequestedOnly
	hits, misses := statuses[belief.ControlHit], statuses[belief.ControlMiss]
	if projected == nil || projected.Rule != old.With.Rule || projected.TriggerHits != old.With.Support || projected.TriggerMisses != old.WithMisses ||
		projected.ControlHits != old.Without.Support+hits || projected.ControlMisses != old.WithoutMisses+misses || projected.Unpaired != old.Unobserved-hits-misses {
		t.Fatal(projected, statuses)
	}
	t.Logf("requested only status=%s controls=%d/%d", projected.Status, projected.ControlHits, projected.ControlHits+projected.ControlMisses)
	a := review.Assessment
	if a == nil || a.Rule != review.Previous.Association.With.Rule || (a.Status == belief.ContrastPositive) != (review.Retained != nil) {
		t.Fatal(review)
	}
	if retained := review.Retained; retained != nil && (a.TriggerHits != retained.With.Support || a.TriggerMisses != retained.WithMisses || a.ControlHits != retained.Without.Support || a.ControlMisses != retained.WithoutMisses || a.Unpaired != retained.Unobserved) {
		t.Fatal(a, retained)
	}
	// Recount just the old rule even when the miner has dropped it.
	counts := map[[2]string]int{}
	total := 0
	err = belief.Explore(ctx, cut, q.Domain, func(c *belief.Case) error {
		var values [2]string
		for i, attr := range []belief.Attribute{a.Rule.If, a.Rule.Then} {
			payload, ok := c.Payload(attr.Source)
			if !ok {
				continue
			}
			attrs, err := m.Decode(attr.Source, payload)
			if err != nil {
				return err
			}
			values[i] = attrs[attr.Field]
		}
		counts[values]++
		total++
		return nil
	})
	if err != nil || counts[[2]string{"true", "true"}] != a.TriggerHits || counts[[2]string{"true", "false"}] != a.TriggerMisses ||
		counts[[2]string{"false", "true"}] != a.ControlHits || counts[[2]string{"false", "false"}] != a.ControlMisses ||
		total != a.TriggerHits+a.TriggerMisses+a.ControlHits+a.ControlMisses+a.Unpaired {
		t.Fatal(a, err)
	}
	// Compare the projection to an independently pinned cut with just
	// the resolved targets withheld. This replay only delays whole rows.
	omit := map[string]bool{}
	for _, result := range review.Results {
		if result.Status == belief.ControlHit || result.Status == belief.ControlMiss {
			omit[result.Request.Trigger.Key] = true
		}
	}
	sources = nil
	for _, c := range cut.Cuts() {
		if c.Name == q.Target {
			c.Complete = false
			c.Refs = slices.DeleteFunc(c.Refs, func(ref evidence.Ref) bool { return omit[ref.Key] })
		}
		sources = append(sources, evidence.Source{Cut: c})
	}
	masked, err := cut.Advance(ctx, db, sources...)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := m.ReviewControlChallenge(ctx, partial, masked, q.Domain, q.Target, q.Policy.MinDiscovery, q.MaxPairs, q.Samples)
	if err != nil || review.WithoutResolved == nil || !reflect.DeepEqual(replay.Assessment, review.WithoutResolved) {
		t.Fatal("masked control replay", err, replay.Assessment, review.WithoutResolved)
	}
	t.Logf("without resolved status=%s omitted=%d", review.WithoutResolved.Status, len(omit))
	t.Logf("control assessment status=%s trigger=%d/%d controls=%d/%d unpaired=%d", a.Status, a.TriggerHits, a.TriggerHits+a.TriggerMisses, a.ControlHits, a.ControlHits+a.ControlMisses, a.Unpaired)
	t.Logf("control replay delayed=%d requests=%d results=%v retained=%t", n/4, len(review.Results), statuses, review.Retained != nil)
}
