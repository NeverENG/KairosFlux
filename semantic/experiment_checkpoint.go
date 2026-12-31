package semantic

import (
	"context"
	"encoding/hex"
	"encoding/json"

	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/immutable"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

const replayPrefix = "kf:experiment-replay:v1:"

type replayCheckpoint struct {
	Refs                 ReplayRevisions
	Target, Source, Base ContextSchema
}

// SaveCheckpoint stores the schema and judgment references, never caller-
// editable impact reports. Keep the evidence and judgment archive as well.
func (r ExperimentReplay) SaveCheckpoint(ctx context.Context, a evidence.Archive) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if a == nil {
		return "", belief.ErrInvalid
	}
	refs, err := r.Revisions()
	if err != nil {
		return "", err
	}
	c := replayCheckpoint{Refs: refs, Target: r.review.target.experiment.Schema, Source: r.review.source.experiment.Schema, Base: r.review.base.experiment.Schema}
	// Require the destination itself to reproduce the saved cut.
	if _, _, err := c.open(ctx, a); err != nil {
		return "", err
	}
	data, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	id := temporal.HashPayload(data)
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := immutable.Put(a, replayPrefix+id, id, data, "experiment-replay"); err != nil {
		return "", err
	}
	return id, nil
}

// OpenReplayCheckpoint reads a saved comparison without moving a head,
// publishing new judgments or needing another evidence cut.
func OpenReplayCheckpoint(ctx context.Context, a evidence.Archive, id string, samples int) (ExperimentReview, error) {
	if samples < 0 {
		return ExperimentReview{}, belief.ErrInvalid
	}
	r, _, err := loadReplayCheckpoint(ctx, a, id)
	if err != nil {
		return ExperimentReview{}, err
	}
	r.Groups, err = belief.CompareAlternatives(ctx, r.base.judgment, r.target.judgment, r.source.judgment, samples)
	if err != nil {
		return ExperimentReview{}, err
	}
	// Export copies so cursor reassignment cannot replace the pinned review.
	target, source := *r.target.judgment, *r.source.judgment
	r.Target, r.Source = &target, &source
	if r.base.judgment != nil {
		base := *r.base.judgment
		r.Base = &base
	}
	return r, nil
}

// ResumeExperimentReplay advances all saved interpretations without
// grouping the previous cut or consulting current branch heads.
func ResumeExperimentReplay(ctx context.Context, a evidence.Archive, id string, next *evidence.Snapshot) (ExperimentReplay, error) {
	if next == nil {
		return ExperimentReplay{}, belief.ErrInvalid
	}
	cut := *next
	r, _, err := loadReplayCheckpoint(ctx, a, id)
	if err != nil {
		return ExperimentReplay{}, err
	}
	return r.Recheck(ctx, &cut)
}

func loadReplayCheckpoint(ctx context.Context, a evidence.Archive, id string) (ExperimentReview, *evidence.Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return ExperimentReview{}, nil, err
	}
	if a == nil || len(id) != 64 {
		return ExperimentReview{}, nil, belief.ErrInvalid
	}
	if _, err := hex.DecodeString(id); err != nil {
		return ExperimentReview{}, nil, belief.ErrInvalid
	}
	raw, err := immutable.ReadView(a, replayPrefix+id, 1, id)
	if err != nil {
		return ExperimentReview{}, nil, err
	}
	var c replayCheckpoint
	if json.Unmarshal(raw, &c) != nil {
		return ExperimentReview{}, nil, belief.ErrInvalid
	}
	return c.open(ctx, a)
}

func (c replayCheckpoint) open(ctx context.Context, a evidence.Archive) (ExperimentReview, *evidence.Snapshot, error) {
	return c.openJudgments(ctx, a, true)
}

// An origin comparison may use initial judgments. Replay checkpoints must
// still have a verified parent reference on every side.
func (c replayCheckpoint) openJudgments(ctx context.Context, a evidence.Archive, requireParent bool) (ExperimentReview, *evidence.Snapshot, error) {
	if (c.Refs.Base == "") != (c.Base == nil) {
		return ExperimentReview{}, nil, belief.ErrInvalid
	}
	s, err := evidence.Open(ctx, a, c.Refs.Snapshot)
	if err != nil {
		return ExperimentReview{}, nil, err
	}
	sources := s.Sources()
	var domain string
	load := func(ref string, schema ContextSchema) (reviewedExperiment, error) {
		m, err := schema.Miner()
		if err != nil {
			return reviewedExperiment{}, err
		}
		b, err := belief.OpenOn(ctx, a, ref, s, m.Program())
		if err != nil {
			return reviewedExperiment{}, err
		}
		h := b.Hypothesis()
		x := Experiment{Schema: schema, Policy: b.Policy()}
		if (requireParent && b.ParentID() == "") || (domain != "" && domain != h.Domain) || json.Unmarshal(h.Parameters, &x.Rule) != nil || x.Rule.If.Source != h.Domain {
			return reviewedExperiment{}, belief.ErrInvalid
		}
		for _, attr := range []belief.Attribute{x.Rule.If, x.Rule.Then} {
			if _, ok := sources[attr.Source]; !ok {
				return reviewedExperiment{}, belief.ErrInvalid
			}
			if _, ok := schema[attr.Source][attr.Field]; !ok {
				return reviewedExperiment{}, belief.ErrInvalid
			}
		}
		domain = h.Domain
		return reviewedExperiment{experiment: x, judgment: b}, nil
	}
	var review ExperimentReview
	if review.target, err = load(c.Refs.Target, c.Target); err != nil {
		return ExperimentReview{}, nil, err
	}
	if review.source, err = load(c.Refs.Source, c.Source); err != nil {
		return ExperimentReview{}, nil, err
	}
	if c.Base != nil {
		if review.base, err = load(c.Refs.Base, c.Base); err != nil {
			return ExperimentReview{}, nil, err
		}
	}
	return review, s, nil
}

// Initial comparisons have no replay parents. Keep them separate from
// replay checkpoints so no consumer can mistake selection for a revision.
const initialPrefix = "kf:experiment-initial:v1:"

type initialCheckpoint struct {
	Refs       ReplayRevisions
	Schema     ContextSchema
	ExampleKey string
}

func (c Competition) saveInitial(ctx context.Context, a evidence.Archive) (string, error) {
	r := c.Review
	refs, err := r.Revisions()
	if err != nil {
		return "", err
	}
	for _, side := range []reviewedExperiment{r.target, r.source} {
		if err := side.experiment.checkPortable(ctx, side.head, side.key, side.judgment); err != nil {
			return "", err
		}
	}
	record := initialCheckpoint{refs, r.target.experiment.Schema, c.ExampleKey}
	if _, _, err := record.open(ctx, a); err != nil {
		return "", err
	}
	raw, err := json.Marshal(record)
	if err != nil {
		return "", err
	}
	id := temporal.HashPayload(raw)
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := immutable.Put(a, initialPrefix+id, id, raw, "experiment-initial"); err != nil {
		return "", err
	}
	return id, nil
}

func loadInitial(ctx context.Context, a evidence.Archive, id string) (ExperimentReview, *evidence.Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return ExperimentReview{}, nil, err
	}
	if a == nil || !studyID(id) {
		return ExperimentReview{}, nil, belief.ErrInvalid
	}
	raw, err := immutable.ReadView(a, initialPrefix+id, 1, id)
	if err != nil {
		return ExperimentReview{}, nil, err
	}
	var record initialCheckpoint
	if json.Unmarshal(raw, &record) != nil {
		return ExperimentReview{}, nil, belief.ErrInvalid
	}
	return record.open(ctx, a)
}

func (c initialCheckpoint) open(ctx context.Context, a evidence.Archive) (ExperimentReview, *evidence.Snapshot, error) {
	if c.Refs.Base != "" || c.ExampleKey == "" || belief.ValidationKey(c.ExampleKey) {
		return ExperimentReview{}, nil, belief.ErrInvalid
	}
	pair := replayCheckpoint{Refs: c.Refs, Target: c.Schema, Source: c.Schema}
	r, cut, err := pair.openJudgments(ctx, a, false)
	if err != nil {
		return ExperimentReview{}, nil, err
	}
	x, y := r.target.experiment, r.source.experiment
	left, right := r.target.judgment, r.source.judgment
	if left.ParentID() != "" || right.ParentID() != "" || x.Policy != y.Policy || x.Rule.If != y.Rule.If || x.Rule.If.Value != "true" ||
		x.Rule.Then.Source != y.Rule.Then.Source || x.Rule.Then.Source == x.Rule.If.Source || x.Rule.Then.Value != "true" || y.Rule.Then.Value != "true" {
		return ExperimentReview{}, nil, belief.ErrInvalid
	}
	l, lok := left.Explain(c.ExampleKey)
	h, hok := right.Explain(c.ExampleKey)
	if !lok || !hok || !(belief.VerdictPair{Left: l.Verdict, Right: h.Verdict}).Opposed() {
		return ExperimentReview{}, nil, belief.ErrInvalid
	}
	return r, cut, nil
}
