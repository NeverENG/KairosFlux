package semantic

import (
	"context"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/branch"
	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

type ExplorationMode string

const (
	RecheckedOnly        ExplorationMode = "rechecked"
	ChallengedPrediction ExplorationMode = "counterexamples"
	ExploredChanges      ExplorationMode = "changes"
)

// ExplorationStep keeps the original lineage separate from any new pair.
// A successful RecheckedOnly step has no new heads. If publication fails,
// inspect Competition.Heads for partial progress; the replay remains usable.
type ExplorationStep struct {
	Replay      ExperimentReplay
	Mode        ExplorationMode
	Competition Competition
	next        *studySelection
}

// StudyDecision allocates the next recheck, never a merge or promotion.
// NewMatches counts new discovery failures matched by the challenger.
// PriorSupport tracks what it would lose on the reference's support set.
type StudyDecision struct {
	Revisions       ReplayRevisions
	FollowChallenge bool
	NewMatches      int
	PriorSupport    belief.Counts
	// FocusAttempts is absent on older checkpoints and searches that
	// did not compare two references for one vocabulary slot.
	FocusAttempts [2]FocusAttempt `json:",omitzero"`
}

type studySelection struct {
	parentID, fromSnapshot string
	decision               StudyDecision
	mode                   ExplorationMode
	original               ExperimentReview
	candidate              *originReview
}

func (d StudyDecision) followChallenge() bool {
	return d.NewMatches-d.PriorSupport.Contradicts > d.PriorSupport.Unknown
}

func (s *studySelection) selected() ExperimentReview {
	if s.decision.FollowChallenge {
		return s.candidate.review
	}
	return s.original
}

// Pin the decision before returning caller-editable reports. Unrelated
// discoveries cannot displace an active study. Ties preserve its lineage.
func (s ExplorationStep) complete(mode ExplorationMode) (ExplorationStep, error) {
	s.Mode = mode
	selection := &studySelection{fromSnapshot: s.Replay.FromSnapshot, mode: mode, original: s.Replay.review, candidate: s.Competition.origins}
	d := &selection.decision
	if mode == ChallengedPrediction {
		d.FocusAttempts = s.Competition.FocusAttempts
		d.NewMatches = s.Competition.NewDisagreements
		d.PriorSupport = s.Competition.PriorSupport
		d.FollowChallenge = d.followChallenge()
	}
	refs, err := selection.selected().Revisions()
	if err != nil {
		return s, err
	}
	d.Revisions = refs
	s.next = selection
	return s, nil
}

// NextStudy returns the discovery-only decision from a successful step.
func (s ExplorationStep) NextStudy() (StudyDecision, error) {
	if s.next == nil {
		return StudyDecision{}, belief.ErrInvalid
	}
	return s.next.decision, nil
}

// ExploreNext opts into following the database's selected pair. Calling
// s.Replay.ExploreNext instead always retains the original lineage.
func (s ExplorationStep) ExploreNext(ctx context.Context, a branch.Store, root *branch.Branch, q Exploration, actor, prefix, key string, rules ...dependency.Rule) (ExplorationStep, error) {
	if s.next == nil {
		return ExplorationStep{}, belief.ErrInvalid
	}
	return s.next.selected().ExploreNext(ctx, a, root, q, actor, prefix, key, rules...)
}

// ResumeExploration verifies a saved replay and advances it on a clean root
// in the same archive. Reuse the verified cut for change detection without
// grouping old disagreements or consulting the original branch heads.
// Supply the exploration settings and publication policy again at each step.
func ResumeExploration(ctx context.Context, a branch.Store, checkpoint string, root *branch.Branch, q Exploration, actor, prefix, key string, rules ...dependency.Rule) (ExplorationStep, error) {
	r, prior, err := loadReplayCheckpoint(ctx, a, checkpoint)
	if err != nil {
		return ExplorationStep{}, err
	}
	return r.resume(ctx, a, prior, root, q, actor, prefix, key, rules...)
}

// ResumeOriginExploration follows the selected pair from its first
// disagreement checkpoint, before any replay exists. Verify both cuts and
// the discovery examples, then use the pair's current cut as the baseline.
// No original branch names or live Competition handles are required.
func ResumeOriginExploration(ctx context.Context, a branch.Store, checkpoint string, root *branch.Branch, q Exploration, actor, prefix, key string, rules ...dependency.Rule) (ExplorationStep, error) {
	opened, err := loadOriginCheckpoint(ctx, a, checkpoint)
	if err != nil {
		return ExplorationStep{}, err
	}
	return opened.review.resume(ctx, a, opened.current, root, q, actor, prefix, key, rules...)
}

func (r ExperimentReview) resume(ctx context.Context, a branch.Store, prior *evidence.Snapshot, root *branch.Branch, q Exploration, actor, prefix, key string, rules ...dependency.Rule) (ExplorationStep, error) {
	if q.Since != nil && q.Since.ID() != prior.ID() {
		return ExplorationStep{}, belief.ErrInvalid
	}
	q.Since = prior
	return r.ExploreNext(ctx, a, root, q, actor, prefix, key, rules...)
}

// ExploreNext advances the same two interpretations. To follow a newly
// proposed pair instead, call ExploreNext on Competition.Review.
func (r ExperimentReplay) ExploreNext(ctx context.Context, a branch.Store, root *branch.Branch, q Exploration, actor, prefix, key string, rules ...dependency.Rule) (ExplorationStep, error) {
	return r.review.ExploreNext(ctx, a, root, q, actor, prefix, key, rules...)
}

// ExploreNext rechecks on root's cut, then tries new discovery failures
// before other changed disagreements. At most one pair is published. Only
// lack of candidates allows fallback; errors never trigger a second attempt.
// Supply a fresh prefix and a clean root in the same archive. Since may
// supply the prior cut to avoid reopening it. Focus is computed internally.
func (r ExperimentReview) ExploreNext(ctx context.Context, a branch.Store, root *branch.Branch, q Exploration, actor, prefix, key string, rules ...dependency.Rule) (ExplorationStep, error) {
	if r.target.judgment == nil || r.source.judgment == nil || q.Focus != nil || q.Domain != r.target.experiment.Rule.If.Source {
		return ExplorationStep{}, belief.ErrInvalid
	}
	m, err := q.validate(a, root, actor, prefix, key)
	if err != nil {
		return ExplorationStep{}, err
	}
	prior := r.target.judgment.SnapshotID()
	if q.Since == nil {
		s, err := evidence.Open(ctx, a, prior)
		if err != nil {
			return ExplorationStep{}, err
		}
		q.Since = s
	} else if q.Since.ID() != prior {
		return ExplorationStep{}, belief.ErrInvalid
	}
	replay, err := r.Recheck(ctx, root.Snapshot())
	if err != nil {
		return ExplorationStep{}, err
	}
	step := ExplorationStep{Replay: replay}
	focus := replay.review.focusFor(prior, replay.Counterexamples)
	if len(focus.keys) > 0 {
		q.Focus = focus
		step.Competition, err = q.run(ctx, a, root, actor, prefix, key, m, nil, rules...)
		if err != ErrNoCompetition || step.Competition.ExampleKey != "" {
			if err != nil {
				return step, err
			}
			return step.complete(ChallengedPrediction)
		}
		q.Focus = nil
	}
	step.Competition, err = q.run(ctx, a, root, actor, prefix, key, m, focus, rules...)
	if err == ErrNoCompetition && step.Competition.ExampleKey == "" {
		return step.complete(RecheckedOnly)
	}
	if err != nil {
		return step, err
	}
	return step.complete(ExploredChanges)
}
