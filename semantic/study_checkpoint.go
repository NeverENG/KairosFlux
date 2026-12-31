package semantic

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"slices"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/branch"
	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/immutable"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

const studyPrefix = "kf:experiment-study:v1:"

// StudyCheckpoint links the original replay and optional competing pair.
// OriginID is empty only when the step published no new competition.
type StudyCheckpoint struct {
	Mode               ExplorationMode
	Decision           StudyDecision
	ReplayID, OriginID string
	ParentID           string `json:",omitempty"`
}

// SaveStudyCheckpoint publishes the decision last. An interrupted save can
// leave reusable child records, but never publishes a partial decision.
func (s ExplorationStep) SaveStudyCheckpoint(ctx context.Context, a evidence.Archive) (string, error) {
	if s.next == nil {
		return "", belief.ErrInvalid
	}
	return s.saveStudy(ctx, a, s.next.parentID)
}

// SaveStudyCheckpointAfter links a live continuation to an already saved
// decision. Matching only the evidence cut is insufficient after a switch.
func (s ExplorationStep) SaveStudyCheckpointAfter(ctx context.Context, a evidence.Archive, parentID string) (string, error) {
	if parentID == "" {
		return "", belief.ErrInvalid
	}
	return s.saveStudy(ctx, a, parentID)
}

func (s ExplorationStep) saveStudy(ctx context.Context, a evidence.Archive, parentID string) (string, error) {
	p := s.next
	if p == nil || a == nil || p.parentID != "" && p.parentID != parentID {
		return "", belief.ErrInvalid
	}
	if parentID != "" {
		parent, err := OpenStudyCheckpoint(ctx, a, parentID)
		if err != nil {
			return "", err
		}
		r := p.original
		from := ReplayRevisions{Snapshot: p.fromSnapshot, Target: r.target.judgment.ParentID(), Source: r.source.judgment.ParentID()}
		if r.base.judgment != nil {
			from.Base = r.base.judgment.ParentID()
		}
		if parent.Decision.Revisions != from {
			return "", belief.ErrInvalid
		}
	}
	record := StudyCheckpoint{Mode: p.mode, Decision: p.decision, ParentID: parentID}
	var err error
	record.ReplayID, err = (ExperimentReplay{review: p.original}).SaveCheckpoint(ctx, a)
	if err != nil {
		return "", err
	}
	if p.candidate != nil {
		record.OriginID, err = (Competition{origins: p.candidate}).SaveOriginCheckpoint(ctx, a)
		if err != nil {
			return "", err
		}
	}
	raw, err := json.Marshal(record)
	if err != nil {
		return "", err
	}
	id := temporal.HashPayload(raw)
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := immutable.Put(a, studyPrefix+id, id, raw, "experiment-study"); err != nil {
		return "", err
	}
	return id, nil
}

func studyID(id string) bool {
	if len(id) != 64 {
		return false
	}
	_, err := hex.DecodeString(id)
	return err == nil
}

// OpenStudyCheckpoint reads the decision and child IDs only. Use the
// respective checkpoint readers to audit each lineage independently.
func OpenStudyCheckpoint(ctx context.Context, a evidence.Reader, id string) (StudyCheckpoint, error) {
	if err := ctx.Err(); err != nil {
		return StudyCheckpoint{}, err
	}
	if a == nil || !studyID(id) {
		return StudyCheckpoint{}, belief.ErrInvalid
	}
	raw, err := immutable.ReadView(a, studyPrefix+id, 1, id)
	if err != nil {
		return StudyCheckpoint{}, err
	}
	var c StudyCheckpoint
	if json.Unmarshal(raw, &c) != nil || !studyID(c.ReplayID) {
		return StudyCheckpoint{}, belief.ErrInvalid
	}
	if !c.valid() || c.ParentID != "" && !studyID(c.ParentID) {
		return StudyCheckpoint{}, belief.ErrInvalid
	}
	return c, nil
}

// Validate the archived selection without opening either child. The
// rejected hypothesis was never verified, so this checks consistency,
// not a replay of the vocabulary search.
func (d StudyDecision) validFocusAttempts() bool {
	if d.FocusAttempts == ([2]FocusAttempt{}) {
		return true
	}
	first, second := d.FocusAttempts[0], d.FocusAttempts[1]
	if !first.Evaluated || first.NewFailures < second.NewFailures || first.ReferenceRevision == second.ReferenceRevision || second.Evaluated != (first.Score < second.Ceiling) {
		return false
	}
	// Older summaries carry only counts. New summaries must retain
	// every available challenger, including the unselected one.
	detailed := first.Challenger != (StudyPrediction{}) || second.Challenger != (StudyPrediction{})
	for _, a := range d.FocusAttempts {
		p := a.PriorSupport
		if !studyID(a.ReferenceRevision) || a.NewFailures < 1 || a.NewMatches < 0 || a.NewMatches > a.NewFailures ||
			!(a.Ceiling > 0 && a.Ceiling <= 1 && a.Score >= 0 && a.Score <= a.Ceiling) ||
			p.Supports < 0 || p.Contradicts < 0 || p.Unknown < 0 || p.Outside != 0 {
			return false
		}
		if !a.Evaluated && a.NewMatches != 0 || a.NewMatches == 0 && p != (belief.Counts{}) {
			return false
		}
		if (a.Score > 0) != (a.NewMatches-p.Contradicts > p.Unknown) {
			return false
		}
		if detailed && a.NewMatches > 0 {
			c := a.Challenger
			r := c.Rule
			if !studyID(c.Hypothesis) || c.Policy.MinDiscovery < 1 || c.Policy.MinValidation < 1 ||
				r.If.Value != "true" || r.Then.Value != "true" || r.If.Source == r.Then.Source ||
				!(a.MinContrast > 0 && a.MinContrast <= 1) ||
				continuationScore(a.NewMatches, p, c.Policy.MinDiscovery, a.MinContrast) != a.Score {
				return false
			}
			fields := ContextSchema{r.If.Source: {r.If.Field: c.Condition}, r.Then.Source: {r.Then.Field: c.Outcome}}
			if _, err := fields.Miner(); err != nil {
				return false
			}
		} else if a.MinContrast != 0 || a.Challenger != (StudyPrediction{}) {
			return false
		}
		if a.Selected && (a.NewMatches != d.NewMatches || p != d.PriorSupport) {
			return false
		}
	}
	return first.Selected != second.Selected && second.Selected == (first.NewMatches == 0 || second.Score > first.Score)
}

func (c StudyCheckpoint) valid() bool {
	d := c.Decision
	r := d.Revisions
	if !studyID(r.Snapshot) || !studyID(r.Target) || !studyID(r.Source) || (r.Base != "" && !studyID(r.Base)) {
		return false
	}
	if c.Mode == ChallengedPrediction {
		p := d.PriorSupport
		return d.validFocusAttempts() && studyID(c.OriginID) && d.NewMatches > 0 && p.Supports >= 0 && p.Unknown >= 0 && p.Contradicts >= 0 && p.Outside == 0 && d.FollowChallenge == d.followChallenge()
	}
	if d.FocusAttempts != ([2]FocusAttempt{}) || d.NewMatches != 0 || d.PriorSupport != (belief.Counts{}) || d.FollowChallenge {
		return false
	}
	return (c.Mode == RecheckedOnly && c.OriginID == "") || (c.Mode == ExploredChanges && studyID(c.OriginID))
}

// ResumeStudy verifies the selected checkpoint and exact judgment IDs
// before advancing. Missing evidence never switches to the other lineage.
func ResumeStudy(ctx context.Context, a branch.Store, id string, root *branch.Branch, q Exploration, actor, prefix, key string, rules ...dependency.Rule) (ExplorationStep, error) {
	r, cut, err := loadSelectedStudy(ctx, a, id)
	if err != nil {
		return ExplorationStep{}, err
	}
	return r.resumeStudy(ctx, a, id, cut, root, q, actor, prefix, key, rules...)
}

func (r ExperimentReview) resumeStudy(ctx context.Context, a branch.Store, id string, cut *evidence.Snapshot, root *branch.Branch, q Exploration, actor, prefix, key string, rules ...dependency.Rule) (ExplorationStep, error) {
	step, err := r.resume(ctx, a, cut, root, q, actor, prefix, key, rules...)
	if err == nil {
		step.next.parentID = id
	}
	return step, err
}

// StudyProgress.ID is the last durable checkpoint, including when a
// callback fails. Step is the last attempted transition (zero before the
// first one). On publication errors check Step.Competition.Heads.
type StudyProgress struct {
	ID   string
	Step ExplorationStep
}

// ExplorationObserver receives waiting diagnostics, the first verified
// competition and then durable study rounds, in order. All hooks are
// optional. A hook error stops consumption without rolling back writes.
type ExplorationObserver struct {
	Waiting  func(DiscoveryReport) error
	Started  func(Competition) error
	Advanced func(StudyProgress) error
}

// FollowExploration consumes one ordered feed across discovery and study.
// It returns the initial pair (nil if still waiting) and the latest study
// progress. Check partial Heads on errors. The first distinct snapshot
// after selection creates the first study checkpoint. Thereafter resume
// with FollowStudy and the same prefix, starting at progress.ID.
func (q Exploration) FollowExploration(ctx context.Context, a branch.Store, root *branch.Branch, actor, prefix, key string, next func(context.Context) (*branch.Branch, error), observe ExplorationObserver, rules ...dependency.Rule) (*Competition, StudyProgress, error) {
	q = q.frozen()
	rules = slices.Clone(rules)
	pair, err := q.AwaitCompetition(ctx, a, root, actor, prefix, key, next, observe.Waiting, rules...)
	if err != nil || pair == nil {
		return pair, StudyProgress{}, err
	}
	pair.InitialID, err = pair.saveInitial(ctx, a)
	if err != nil {
		return pair, StudyProgress{}, err
	}
	// The producer may have reused its root handle while waiting.
	// Start from the winning evidence, never from the original root.
	cut := *pair.Heads[0].Snapshot()
	if observe.Started != nil {
		if err := observe.Started(*pair); err != nil {
			return pair, StudyProgress{}, err
		}
	}
	progress, err := q.followStudy(ctx, a, "", pair.Review, &cut, actor, prefix, key, next, observe.Advanced, rules...)
	return pair, progress, err
}

// FollowInitial resumes a pair archived by FollowExploration before
// its first recheck. It never rereads live branch heads or reranks the
// original candidates. Switch to FollowStudy once progress.ID is set.
func (q Exploration) FollowInitial(ctx context.Context, a branch.Store, initialID, actor, prefix, key string, next func(context.Context) (*branch.Branch, error), accept func(StudyProgress) error, rules ...dependency.Rule) (StudyProgress, error) {
	return q.resumeFeed(ctx, a, initialID, true, actor, prefix, key, next, accept, rules...)
}

// FollowStudy advances a saved study on ordered clean roots until next
// returns (nil, nil). Each distinct cut, including validation-only updates,
// gets a linked checkpoint before accept. Adjacent duplicates are ignored.
// next must honor cancellation. Use a reserved prefix and ReuseExact for
// idempotent replay after a failure between fork and checkpoint publication.
func (q Exploration) FollowStudy(ctx context.Context, a branch.Store, id, actor, prefix, key string, next func(context.Context) (*branch.Branch, error), accept func(StudyProgress) error, rules ...dependency.Rule) (StudyProgress, error) {
	return q.resumeFeed(ctx, a, id, false, actor, prefix, key, next, accept, rules...)
}

func (q Exploration) resumeFeed(ctx context.Context, a branch.Store, id string, initial bool, actor, prefix, key string, next func(context.Context) (*branch.Branch, error), accept func(StudyProgress) error, rules ...dependency.Rule) (StudyProgress, error) {
	if next == nil || q.Since != nil || q.Focus != nil || !valid(actor) || !valid(prefix) || !valid(key) {
		return StudyProgress{}, belief.ErrInvalid
	}
	q = q.frozen()
	rules = slices.Clone(rules)
	if _, err := q.discoveryMiner(); err != nil {
		return StudyProgress{}, err
	}
	load := loadSelectedStudy
	if initial {
		load = loadInitial
	}
	review, cut, err := load(ctx, a, id)
	if initial {
		id = ""
	}
	if err != nil {
		return StudyProgress{}, err
	}
	if q.Domain != review.target.experiment.Rule.If.Source {
		return StudyProgress{}, belief.ErrInvalid
	}
	return q.followStudy(ctx, a, id, review, cut, actor, prefix, key, next, accept, rules...)
}

func (q Exploration) followStudy(ctx context.Context, a branch.Store, id string, review ExperimentReview, cut *evidence.Snapshot, actor, prefix, key string, next func(context.Context) (*branch.Branch, error), accept func(StudyProgress) error, rules ...dependency.Rule) (StudyProgress, error) {
	progress := StudyProgress{ID: id}
	current := cut.ID()
	for {
		if err := ctx.Err(); err != nil {
			return progress, err
		}
		head, err := next(ctx)
		if err != nil {
			return progress, err
		}
		if err := ctx.Err(); err != nil {
			return progress, err
		}
		if head == nil {
			return progress, nil
		}
		if !validExplorationRoot(a, head, actor, prefix, key) {
			return progress, belief.ErrInvalid
		}
		dest := head.Snapshot().ID()
		if dest == current {
			continue
		}
		// Reload the exact selected lineage after exposing a step to
		// callers. The public reports never select the next hypothesis.
		if cut == nil {
			review, cut, err = loadSelectedStudy(ctx, a, progress.ID)
			if err != nil {
				return progress, err
			}
		}
		parent := progress.ID
		if parent == "" {
			parent = current
		}
		name := prefix + "/" + parent + "/" + dest
		step, err := review.resumeStudy(ctx, a, progress.ID, cut, head, q, actor, name, key, rules...)
		progress.Step = step
		if err != nil {
			return progress, err
		}
		saved, err := step.SaveStudyCheckpoint(ctx, a)
		if err != nil {
			return progress, err
		}
		progress.ID = saved
		current = dest
		review, cut = ExperimentReview{}, nil
		if accept != nil {
			if err := accept(progress); err != nil {
				return progress, err
			}
		}
	}
}

func loadSelectedStudy(ctx context.Context, a evidence.Archive, id string) (ExperimentReview, *evidence.Snapshot, error) {
	c, err := OpenStudyCheckpoint(ctx, a, id)
	if err != nil {
		return ExperimentReview{}, nil, err
	}
	var r ExperimentReview
	var cut *evidence.Snapshot
	if c.Decision.FollowChallenge {
		opened, err := loadOriginCheckpoint(ctx, a, c.OriginID)
		if err != nil {
			return ExperimentReview{}, nil, err
		}
		r, cut = opened.review, opened.current
	} else {
		r, cut, err = loadReplayCheckpoint(ctx, a, c.ReplayID)
		if err != nil {
			return ExperimentReview{}, nil, err
		}
	}
	refs, err := r.Revisions()
	if err != nil || refs != c.Decision.Revisions {
		return ExperimentReview{}, nil, belief.ErrInvalid
	}
	return r, cut, nil
}

// StudyRound identifies one saved choice, including its unselected path.
type StudyRound struct {
	ID string
	StudyCheckpoint
}

// StudyHistory follows decision records across interpretation switches.
// Return (after, latest] oldest first. Empty after follows the chain to its
// first saved decision. Child judgments and evidence are not loaded here.
func StudyHistory(ctx context.Context, a evidence.Reader, latest, after string, maxRounds int) ([]StudyRound, error) {
	return studyHistory(ctx, a, latest, after, maxRounds, nil)
}

func studyHistory(ctx context.Context, a evidence.Reader, latest, after string, maxRounds int, cursor *ReplayRevisions) ([]StudyRound, error) {
	if a == nil || maxRounds < 1 || !studyID(latest) || after != "" && !studyID(after) {
		return nil, belief.ErrInvalid
	}
	var rounds []StudyRound
	for id := latest; ; {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if id == after {
			if id != "" {
				boundary, err := OpenStudyCheckpoint(ctx, a, id)
				if err != nil {
					return nil, err
				}
				if cursor != nil {
					*cursor = boundary.Decision.Revisions
				}
			}
			slices.Reverse(rounds)
			return rounds, nil
		}
		if id == "" {
			return nil, belief.ErrInvalid
		}
		if len(rounds) == maxRounds {
			return nil, ErrReplayLimit
		}
		record, err := OpenStudyCheckpoint(ctx, a, id)
		if err != nil {
			return nil, err
		}
		rounds = append(rounds, StudyRound{ID: id, StudyCheckpoint: record})
		id = record.ParentID
	}
}

// StudyCounterexampleRound describes the pair actually rechecked in this
// round. Left and Right in Updates refer to Target and Source respectively.
// Decision.Revisions identifies the pair selected for the following round.
type StudyCounterexampleRound struct {
	StudyRound
	CounterexampleRound
	TargetHypothesis, SourceHypothesis string
}

// StudyCounterexampleHistory rebuilds discovery updates across study switches.
// The interval is (after, latest], as for StudyHistory. A switch is not an
// update to the old hypothesis. Keep empty rounds to advance the cursor.
// No partial history is returned if a replay is missing or detached.
func StudyCounterexampleHistory(ctx context.Context, a evidence.Archive, latest, after string, maxRounds int) ([]StudyCounterexampleRound, error) {
	return studyReplayHistory(ctx, a, latest, after, maxRounds, func(row StudyCounterexampleRound, prior, current ExperimentReview) (StudyCounterexampleRound, error) {
		updates, err := belief.DiscoveryCounterexamples(ctx, prior.target.judgment, prior.source.judgment, current.target.judgment, current.source.judgment)
		row.Updates = updates
		return row, err
	})
}

// StudyDiscoveryRound keeps contradiction changes and outcomes of the
// preceding collection plan on the same verified replay.
type StudyDiscoveryRound struct {
	StudyCounterexampleRound
	// UnknownChanges covers discovery cases outside Updates, even when
	// the corresponding record was never selected for collection.
	UnknownChanges         []belief.UnknownUpdate
	TargetGaps, SourceGaps []belief.GapChange
	Refresh                []RefreshReview
	// Switch is populated only when this round selects the challenger.
	// Updates and Refresh still describe the outgoing comparison.
	Switch *StudySwitch
}

// StudySwitch seeds the incoming pair's existing discovery work. Each
// list has its own record budget. Continue Counterexamples.Next with
// OpenStudyCounterexamples on the enclosing round's ID.
type StudySwitch struct {
	Predictions     StudyPredictions
	Counterexamples StudyCounterexamplePage
	Refresh         []StudyRefreshRequest
	// RefreshNext resumes immediately after Refresh on this round's view.
	RefreshNext  StudyRefreshCursor
	RefreshTotal int
}

func (row StudyCounterexampleRound) openSwitch(ctx context.Context, a evidence.Archive, budget int) (*StudySwitch, error) {
	origin, err := loadOriginCheckpoint(ctx, a, row.OriginID)
	if err != nil {
		return nil, err
	}
	if len(origin.report.Traces) == 0 || origin.report.Traces[0].PriorSnapshot != row.From.Snapshot {
		return nil, belief.ErrInvalid
	}
	view, err := newStudyCounterexampleView(row.ID, origin.review)
	if err != nil {
		return nil, err
	}
	if view.header.Revisions != row.Decision.Revisions {
		return nil, belief.ErrInvalid
	}
	var out StudySwitch
	if out.Predictions, err = view.Predictions(); err != nil {
		return nil, err
	}
	if out.Counterexamples, err = view.Page(ctx, StudyCounterexampleCursor{}, budget); err != nil {
		return nil, err
	}
	page, err := view.RefreshPage(ctx, StudyRefreshCursor{}, budget)
	if err != nil {
		return nil, err
	}
	out.Refresh, out.RefreshNext, out.RefreshTotal = page.Requests, page.Next, page.Total
	return &out, nil
}

// StudyDiscoveryHistory rebuilds (after, latest] in chronological order.
// The same positive record budget is applied to every parent cut. This
// reconstructs planned requests, not proof that an adapter executed them.
// Validation cases and the optional merge base are excluded from planning.
func StudyDiscoveryHistory(ctx context.Context, a evidence.Archive, latest, after string, maxRounds, budget int) ([]StudyDiscoveryRound, error) {
	_, rounds, err := studyDiscoveryHistory(ctx, a, latest, after, maxRounds, budget, false)
	return rounds, err
}

// OpenStudyDiscovery recovers the starting comparison and all subsequent
// discovery changes from a single study ID. The baseline is the direct
// parent of the first saved replay, even for a chain started mid-study.
// Its page cursors are distinct from the first round's selected view.
// On error neither the baseline nor partial updates are returned.
func OpenStudyDiscovery(ctx context.Context, a evidence.Archive, latest string, maxRounds, budget int) (*StudyCounterexampleView, []StudyDiscoveryRound, error) {
	return studyDiscoveryHistory(ctx, a, latest, "", maxRounds, budget, true)
}

func studyDiscoveryHistory(ctx context.Context, a evidence.Archive, latest, after string, maxRounds, budget int, keepBaseline bool) (*StudyCounterexampleView, []StudyDiscoveryRound, error) {
	if budget < 1 {
		return nil, nil, belief.ErrInvalid
	}
	var baseline *StudyCounterexampleView
	selection := RefreshSelection{Budget: budget, DiscoveryOnly: true}
	rounds, err := studyReplayHistory(ctx, a, latest, after, maxRounds, func(row StudyCounterexampleRound, prior, current ExperimentReview) (StudyDiscoveryRound, error) {
		if keepBaseline && baseline == nil {
			view, err := newStudyCounterexampleView("baseline/"+row.ID, prior)
			if err != nil {
				return StudyDiscoveryRound{}, err
			}
			baseline = view
		}
		delta, err := belief.CompareDiscovery(ctx, prior.target.judgment, prior.source.judgment, current.target.judgment, current.source.judgment)
		if err != nil {
			return StudyDiscoveryRound{}, err
		}
		row.Updates = delta.Counterexamples
		result := StudyDiscoveryRound{StudyCounterexampleRound: row, UnknownChanges: delta.UnknownChanges}
		gaps := func(parent, side reviewedExperiment) ([]belief.GapChange, error) {
			if parent.judgment.Verification().Discovery.Unknown == 0 || side.judgment.Verification().Discovery.Unknown == 0 {
				return nil, nil
			}
			m, err := side.experiment.Schema.Miner()
			if err != nil {
				return nil, err
			}
			return m.DiscoveryGapChanges(ctx, parent.judgment, side.judgment)
		}
		if result.TargetGaps, err = gaps(prior.target, current.target); err != nil {
			return StudyDiscoveryRound{}, err
		}
		if result.SourceGaps, err = gaps(prior.source, current.source); err != nil {
			return StudyDiscoveryRound{}, err
		}
		result.Refresh, err = current.reviewRefreshFrom(ctx, prior, selection)
		if err == nil && row.Decision.FollowChallenge {
			result.Switch, err = row.openSwitch(ctx, a, budget)
		}
		return result, err
	})
	if err != nil {
		return nil, nil, err
	}
	return baseline, rounds, nil
}

func studyReplayHistory[T any](ctx context.Context, a evidence.Archive, latest, after string, maxRounds int, project func(StudyCounterexampleRound, ExperimentReview, ExperimentReview) (T, error)) ([]T, error) {
	var expected ReplayRevisions
	rounds, err := studyHistory(ctx, a, latest, after, maxRounds, &expected)
	if err != nil {
		return nil, err
	}
	var out []T
	var prior ExperimentReview
	for _, round := range rounds {
		current, _, err := loadReplayCheckpoint(ctx, a, round.ReplayID)
		if err != nil {
			return nil, err
		}
		to, err := current.Revisions()
		selected := round.Decision.Revisions
		if err != nil || selected.Snapshot != to.Snapshot || (!round.Decision.FollowChallenge && selected != to) {
			return nil, belief.ErrInvalid
		}
		if a := round.Decision.FocusAttempts; a[0].Evaluated {
			x, y := a[0].ReferenceRevision, a[1].ReferenceRevision
			if !(x == to.Target && y == to.Source || x == to.Source && y == to.Target) {
				return nil, belief.ErrInvalid
			}
		}
		// A contiguous run reuses the preceding verified judgments. At a
		// switch, follow this replay's own parents, never the discarded pair.
		if prior.target.judgment == nil {
			prior, err = (ExperimentReplay{review: current}).atRound(ctx, 1)
			if err != nil {
				return nil, err
			}
		}
		from, err := prior.Revisions()
		if err != nil || (expected.Snapshot != "" && from != expected) || (from.Base == "") != (to.Base == "") ||
			(to.Base != "" && current.base.judgment.ParentID() != from.Base) {
			return nil, belief.ErrInvalid
		}
		left, right := current.target.judgment, current.source.judgment
		entry, err := project(StudyCounterexampleRound{
			StudyRound:          round,
			CounterexampleRound: CounterexampleRound{From: from, To: to},
			TargetHypothesis:    left.Hypothesis().ID(), SourceHypothesis: right.Hypothesis().ID(),
		}, prior, current)
		if err != nil {
			return nil, err
		}
		out = append(out, entry)
		expected = selected
		prior = current
		if round.Decision.FollowChallenge {
			prior = ExperimentReview{}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// FocusVerification separates post-selection evidence from search scores.
// Attempt indexes Decision.FocusAttempts in the supplied study.
type FocusVerification struct {
	Attempt              int
	Snapshot, Hypothesis string
	Selected             bool
	Verification         belief.Verification
	// Prior identifies the reference revision. Candidate is empty since
	// the preview is read-only. Hypothesis identifies the proposed rule.
	Counterexamples belief.CounterexampleAudit
}

// VerifyStudyCandidates replays both shortlisted rules on the same archived
// cut without publishing a judgment or feeding validation back into selection.
// Missing definitions (including older summaries) yield no entry.
func VerifyStudyCandidates(ctx context.Context, a evidence.Archive, id string) ([]FocusVerification, error) {
	study, err := OpenStudyCheckpoint(ctx, a, id)
	if err != nil {
		return nil, err
	}
	attempts := study.Decision.FocusAttempts
	if attempts[0].Challenger.Hypothesis == "" && attempts[1].Challenger.Hypothesis == "" {
		return nil, nil
	}
	review, cut, err := loadFocusReview(ctx, a, study)
	if err != nil {
		return nil, err
	}
	var results []FocusVerification
	for i, attempt := range attempts {
		candidate := attempt.Challenger
		if candidate.Hypothesis == "" {
			continue
		}
		view, err := review.focusView(attempt, cut)
		if err != nil {
			return nil, err
		}
		verification, audit, err := view.miner.PreviewAgainst(ctx, view.reference, candidate.Rule, candidate.Policy, candidate.Hypothesis)
		if err != nil {
			return nil, err
		}
		results = append(results, FocusVerification{Attempt: i, Snapshot: view.reference.SnapshotID(), Hypothesis: candidate.Hypothesis, Selected: attempt.Selected, Verification: verification, Counterexamples: audit})
	}
	return results, nil
}

func loadFocusReview(ctx context.Context, a evidence.Archive, study StudyCheckpoint) (ExperimentReview, *evidence.Snapshot, error) {
	review, cut, err := loadReplayCheckpoint(ctx, a, study.ReplayID)
	if err != nil {
		return ExperimentReview{}, nil, err
	}
	if cut.ID() != study.Decision.Revisions.Snapshot {
		return ExperimentReview{}, nil, belief.ErrInvalid
	}
	for _, attempt := range study.Decision.FocusAttempts {
		if attempt.ReferenceRevision != review.target.judgment.ID() && attempt.ReferenceRevision != review.source.judgment.ID() {
			return ExperimentReview{}, nil, belief.ErrInvalid
		}
	}
	return review, cut, nil
}

func (review ExperimentReview) focusView(attempt FocusAttempt, cut *evidence.Snapshot) (studyCandidateView, error) {
	reference := review.target
	if attempt.ReferenceRevision == review.source.judgment.ID() {
		reference = review.source
	}
	candidate := attempt.Challenger
	if candidate.Hypothesis == "" {
		return studyCandidateView{}, belief.ErrInvalid
	}
	// The two-slot schema pins the archived reference first. Its
	// outcome field contributes to the challenger's schema identity.
	old := reference.experiment
	r := candidate.Rule
	if old.Rule.If != r.If || old.Rule.Then.Source != r.Then.Source || old.Rule.Then.Field == r.Then.Field || old.Schema[r.If.Source][r.If.Field] != candidate.Condition {
		return studyCandidateView{}, belief.ErrInvalid
	}
	schema := ContextSchema{
		r.If.Source:   {r.If.Field: candidate.Condition},
		r.Then.Source: {old.Rule.Then.Field: old.Schema[r.Then.Source][old.Rule.Then.Field], r.Then.Field: candidate.Outcome},
	}
	miner, err := schema.Miner()
	if err != nil {
		return studyCandidateView{}, err
	}
	return studyCandidateView{reference: reference.judgment, referenceField: old.Rule.Then.Field, miner: miner, attempt: attempt, cut: cut}, nil
}

// StudyCandidateCases returns discovery evidence for one archived attempt,
// including an unselected challenger. An absent definition is not an empty
// counterexample set. Use the attempt index from VerifyStudyCandidates.
func StudyCandidateCases(ctx context.Context, a evidence.Archive, id string, index, perPair int) ([]belief.CounterexampleCase, error) {
	if perPair < 1 {
		return nil, belief.ErrInvalid
	}
	view, err := openStudyCandidate(ctx, a, id, index)
	if err != nil {
		return nil, err
	}
	c := view.attempt.Challenger
	return view.miner.PreviewCounterexamples(ctx, view.reference, c.Rule, c.Hypothesis, perPair)
}

// StudyCandidateEvidence looks up the frozen source pins and missing
// addresses for specific discovery keys, without decoding other cases' payloads.
// Reference is the attempted rule, Candidate can be unpublished.
func StudyCandidateEvidence(ctx context.Context, a evidence.Archive, id string, index int, keys []string) ([]belief.CaseEvidence, error) {
	if len(keys) == 0 {
		return nil, belief.ErrInvalid
	}
	view, err := openStudyCandidate(ctx, a, id, index)
	if err != nil {
		return nil, err
	}
	c := view.attempt.Challenger
	return view.miner.PreviewEvidence(ctx, view.reference, c.Rule, c.Hypothesis, keys)
}

type studyCandidateView struct {
	referenceField string
	reference      *belief.Belief
	miner          belief.Miner
	attempt        FocusAttempt
	cut            *evidence.Snapshot
}

func openStudyCandidate(ctx context.Context, a evidence.Archive, id string, index int) (studyCandidateView, error) {
	if index < 0 || index >= 2 {
		return studyCandidateView{}, belief.ErrInvalid
	}
	study, err := OpenStudyCheckpoint(ctx, a, id)
	if err != nil {
		return studyCandidateView{}, err
	}
	attempt := study.Decision.FocusAttempts[index]
	candidate := attempt.Challenger
	if candidate.Hypothesis == "" {
		return studyCandidateView{}, belief.ErrInvalid
	}
	review, cut, err := loadFocusReview(ctx, a, study)
	if err != nil {
		return studyCandidateView{}, err
	}
	return review.focusView(attempt, cut)
}

// StudyCandidateGaps returns discovery-only blockers for a frozen candidate.
// Samples can be resolved with StudyCandidateEvidence on the same attempt.
func StudyCandidateGaps(ctx context.Context, a evidence.Archive, id string, index, perGroup int) ([]belief.CandidateGap, error) {
	if perGroup < 1 {
		return nil, belief.ErrInvalid
	}
	view, err := openStudyCandidate(ctx, a, id, index)
	if err != nil {
		return nil, err
	}
	c := view.attempt.Challenger
	return view.miner.PreviewGaps(ctx, view.reference, c.Rule, c.Hypothesis, perGroup)
}

// StudyCandidateImpact independently recounts discovery gains and losses
// against the archived reference and its parent, including unpublished rules.
// A mismatch with the recorded decision is an error, never a partial report.
func StudyCandidateImpact(ctx context.Context, a evidence.Archive, id string, index, perPair int) (belief.CandidateImpact, error) {
	if perPair < 1 {
		return belief.CandidateImpact{}, belief.ErrInvalid
	}
	view, err := openStudyCandidate(ctx, a, id, index)
	if err != nil {
		return belief.CandidateImpact{}, err
	}
	c := view.attempt.Challenger
	result, err := view.miner.PreviewImpact(ctx, view.reference, c.Rule, c.Hypothesis, perPair)
	if err != nil {
		return belief.CandidateImpact{}, err
	}
	attempt := view.attempt
	n := result.NewFailures
	if n.Supports+n.Contradicts+n.Unknown+n.Outside != attempt.NewFailures || n.Supports != attempt.NewMatches || result.PriorSupport != attempt.PriorSupport {
		return belief.CandidateImpact{}, belief.ErrInvalid
	}
	return result, nil
}

// FocusContrast compares the two discovery cohorts for each rule in the
// frozen two-outcome schema. The reference proposal belongs to that schema,
// so use ReferenceRevision to locate the original judgment.
type FocusContrast struct {
	ReferenceRevision    string
	Reference, Candidate belief.Association
}

// StudyCandidateContrast recounts the observed trigger and control rows for
// a shortlisted candidate, including an unpublished one. No validation rows
// enter the comparison. The archived minimum must agree with the recount.
func StudyCandidateContrast(ctx context.Context, a evidence.Archive, id string, index int) (FocusContrast, error) {
	view, err := openStudyCandidate(ctx, a, id, index)
	if err != nil {
		return FocusContrast{}, err
	}
	return view.contrast(ctx, nil)
}

func (view studyCandidateView) contrast(ctx context.Context, visit func(string, map[string]string, map[string]string)) (FocusContrast, error) {
	candidate := view.attempt.Challenger
	r := candidate.Rule
	// focusView reconstructs exactly one trigger and two outcomes.
	pairs, err := view.miner.ObserveAlignedContrasts(ctx, view.cut, r.If.Source, r.Then.Source, candidate.Policy.MinDiscovery, 2, visit)
	if err != nil {
		return FocusContrast{}, err
	}
	return recountContrast(view.attempt, view.reference.Verification().Discovery, pairs)
}

func recountContrast(attempt FocusAttempt, counts belief.Counts, pairs []belief.Association) (FocusContrast, error) {
	if len(pairs) != 2 {
		return FocusContrast{}, belief.ErrInvalid
	}
	ref, candidate := pairs[0], pairs[1]
	if ref.With.Rule == attempt.Challenger.Rule {
		ref, candidate = candidate, ref
	}
	if candidate.With.Rule != attempt.Challenger.Rule || candidate.With.Hypothesis.ID() != attempt.Challenger.Hypothesis ||
		ref.With.Rule == candidate.With.Rule || ref.With.Support != counts.Supports || ref.WithMisses != counts.Contradicts ||
		min(ref.Difference(), candidate.Difference()) != attempt.MinContrast {
		return FocusContrast{}, belief.ErrInvalid
	}
	return FocusContrast{ReferenceRevision: attempt.ReferenceRevision, Reference: ref, Candidate: candidate}, nil
}

// ControlValue is an observed outcome when the trigger is explicitly false.
// A control hit is not a counterexample to the forward implication.
type ControlValue string

const (
	ControlHit     ControlValue = "hit"
	ControlMiss    ControlValue = "miss"
	ControlUnknown ControlValue = "unknown"
)

// ControlSample pins the records read for contrast, including the outcome
// skipped by strict implication evaluation. Outcome is zero for an absent row.
type ControlSample struct{ Trigger, Outcome evidence.Ref }

type ControlGroup struct {
	Reference, Candidate ControlValue
	MissingRecord        bool
	Count                int
	Samples              []ControlSample
}

type FocusControls struct {
	Contrast                                   FocusContrast
	Groups                                     []ControlGroup
	ReferenceSensitivity, CandidateSensitivity belief.ControlSensitivity
}

// StudyCandidateControls counts paired discovery controls and samples up to
// perGroup records per outcome combination in key order. The same scan must
// reproduce the archived contrast before any samples are returned.
func StudyCandidateControls(ctx context.Context, a evidence.Archive, id string, index, perGroup int) (FocusControls, error) {
	if perGroup < 1 {
		return FocusControls{}, belief.ErrInvalid
	}
	view, err := openStudyCandidate(ctx, a, id, index)
	if err != nil {
		return FocusControls{}, err
	}
	var result FocusControls
	result.Contrast, err = view.contrast(ctx, view.controlSampler(perGroup, &result))
	if err != nil {
		return FocusControls{}, err
	}
	// Use full group counts, independent of the sample budget. A control
	// can be observed for one field and unknown for the other.
	refUnknown, candidateUnknown := 0, 0
	for _, g := range result.Groups {
		if g.Reference == ControlUnknown {
			refUnknown += g.Count
		}
		if g.Candidate == ControlUnknown {
			candidateUnknown += g.Count
		}
	}
	result.ReferenceSensitivity, err = result.Contrast.Reference.ControlSensitivity(refUnknown)
	if err != nil {
		return FocusControls{}, err
	}
	result.CandidateSensitivity, err = result.Contrast.Candidate.ControlSensitivity(candidateUnknown)
	if err != nil {
		return FocusControls{}, err
	}
	return result, nil
}

func controlValue(value string) ControlValue {
	switch value {
	case "true":
		return ControlHit
	case "false":
		return ControlMiss
	default:
		return ControlUnknown
	}
}

func (view studyCandidateView) controlSampler(limit int, result *FocusControls) func(string, map[string]string, map[string]string) {
	rule := view.attempt.Challenger.Rule
	sources := view.cut.Sources()
	domain, target := sources[rule.If.Source], sources[rule.Then.Source]
	type pair struct {
		ref, candidate ControlValue
		missing        bool
	}
	indices := map[pair]int{}
	return func(key string, left, right map[string]string) {
		if left[rule.If.Field] != "false" {
			return
		}
		ref, candidate := controlValue(right[view.referenceField]), controlValue(right[rule.Then.Field])
		// Only an entirely unknown pair needs a lookup to classify absence.
		var outcome evidence.Ref
		present := true
		if ref == ControlUnknown && candidate == ControlUnknown {
			outcome, present = target.Lookup(key)
		}
		p := pair{ref, candidate, !present}
		i, ok := indices[p]
		if !ok {
			i = len(result.Groups)
			indices[p] = i
			result.Groups = append(result.Groups, ControlGroup{Reference: ref, Candidate: candidate, MissingRecord: p.missing})
		}
		group := &result.Groups[i]
		group.Count++
		if len(group.Samples) < limit {
			trigger, _ := domain.Lookup(key)
			if present && outcome.Seq == 0 {
				outcome, _ = target.Lookup(key)
			}
			group.Samples = append(group.Samples, ControlSample{Trigger: trigger, Outcome: outcome})
		}
	}
}
