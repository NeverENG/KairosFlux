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

const originPrefix = "kf:experiment-origins:v1:"

type originCheckpoint struct {
	Prior    string
	Refs     ReplayRevisions
	Schema   ContextSchema
	Examples DisagreementExamples
}

// OriginReport reconstructs the selected discovery examples, not a new
// ranking. Traces correspond to Examples.Keys in order.
type OriginReport struct {
	Examples DisagreementExamples
	Traces   []OriginTrace
}

// SaveOriginCheckpoint stores references and the frozen schema, never raw
// excerpts or editable reports. Keep both snapshots and the judgment archive.
func (c Competition) SaveOriginCheckpoint(ctx context.Context, a evidence.Archive) (string, error) {
	p := c.origins
	if a == nil || p == nil {
		return "", belief.ErrInvalid
	}
	refs, err := p.review.Revisions()
	if err != nil {
		return "", err
	}
	record := originCheckpoint{p.prior, refs, p.review.target.experiment.Schema, p.examples}
	if _, err := record.open(ctx, a); err != nil {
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
	if err := immutable.Put(a, originPrefix+id, id, raw, "experiment-origins"); err != nil {
		return "", err
	}
	return id, nil
}

// OpenOriginCheckpoint verifies both cuts and reclassifies each sample.
// No branch head or original Competition handle is required.
func OpenOriginCheckpoint(ctx context.Context, a evidence.Archive, id string) (OriginReport, error) {
	opened, err := loadOriginCheckpoint(ctx, a, id)
	return opened.report, err
}

// Keep the verified current cut only for callers continuing the comparison.
// Reading a report alone should not retain the whole evidence archive.
type openedOrigin struct {
	report  OriginReport
	review  ExperimentReview
	current *evidence.Snapshot
}

func loadOriginCheckpoint(ctx context.Context, a evidence.Archive, id string) (openedOrigin, error) {
	if err := ctx.Err(); err != nil {
		return openedOrigin{}, err
	}
	if a == nil || len(id) != 64 {
		return openedOrigin{}, belief.ErrInvalid
	}
	if _, err := hex.DecodeString(id); err != nil {
		return openedOrigin{}, belief.ErrInvalid
	}
	raw, err := immutable.ReadView(a, originPrefix+id, 1, id)
	if err != nil {
		return openedOrigin{}, err
	}
	var record originCheckpoint
	if json.Unmarshal(raw, &record) != nil {
		return openedOrigin{}, belief.ErrInvalid
	}
	return record.open(ctx, a)
}

func (c originCheckpoint) open(ctx context.Context, a evidence.Archive) (openedOrigin, error) {
	if c.Refs.Base != "" || len(c.Examples.Keys()) == 0 {
		return openedOrigin{}, belief.ErrInvalid
	}
	pair := replayCheckpoint{Refs: c.Refs, Target: c.Schema, Source: c.Schema}
	r, now, err := pair.openJudgments(ctx, a, false)
	if err != nil {
		return openedOrigin{}, err
	}
	x, y := r.target.experiment.Rule, r.source.experiment.Rule
	if x.If.Source != y.If.Source || x.If.Value != "true" || y.If.Value != "true" ||
		c.Schema[x.If.Source][x.If.Field] != c.Schema[y.If.Source][y.If.Field] ||
		x.Then.Source != y.Then.Source || x.Then.Source == x.If.Source || x.Then.Value != "true" || y.Then.Value != "true" {
		return openedOrigin{}, belief.ErrInvalid
	}
	prior, err := evidence.Open(ctx, a, c.Prior)
	if err != nil {
		return openedOrigin{}, err
	}
	if prior.Scope() != now.Scope() || prior.ID() == now.ID() {
		return openedOrigin{}, belief.ErrInvalid
	}
	views := prior.Sources()
	if len(views) != len(now.Sources()) {
		return openedOrigin{}, belief.ErrInvalid
	}
	for name := range now.Sources() {
		if _, ok := views[name]; !ok {
			return openedOrigin{}, belief.ErrInvalid
		}
	}
	p := originReview{c.Prior, c.Examples, r}
	traces, err := p.explainOn(ctx, prior)
	if err != nil {
		return openedOrigin{}, err
	}
	var check Competition
	check.Choices[0].With.Rule, check.Choices[1].With.Rule = x, y
	for _, t := range traces {
		left, right := t.Current.Target.Witness, t.Current.Source.Witness
		if belief.ValidationKey(t.Key) || !(belief.VerdictPair{Left: left.Verdict, Right: right.Verdict}).Opposed() {
			return openedOrigin{}, belief.ErrInvalid
		}
		old := alignedCase{left: map[string]string{}, right: map[string]string{}, missing: len(t.Missing) > 0, uncertain: len(t.Missing) == 0 && len(t.Unconfirmed) > 0}
		if t.PriorTrigger != nil {
			old.left[x.If.Field] = t.PriorTrigger.Value
		}
		if t.PriorLeader != nil {
			old.right[x.Then.Field] = t.PriorLeader.Value
		}
		if t.PriorChallenger != nil {
			old.right[y.Then.Field] = t.PriorChallenger.Value
		}
		direction := check.disagreement(old.left, old.right)
		if direction != "" && (direction == "true") == (left.Verdict == belief.Supports) {
			return openedOrigin{}, belief.ErrInvalid
		}
		check.recordOrigin(t.Key, old, direction)
	}
	if check.OriginExamples != c.Examples {
		return openedOrigin{}, belief.ErrInvalid
	}
	return openedOrigin{report: OriginReport{c.Examples, traces}, review: r, current: now}, nil
}
