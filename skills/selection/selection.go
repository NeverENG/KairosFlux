// Package selection exposes one operator-approved evidence selection over
// A2A. Requests can refresh that selection, never supply a query or write data
// to the source database. The operator owns authentication and archive access.
package selection

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"

	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

const SkillID = "kairosflux.selection.refresh.v1"

type request struct {
	Scope evidence.Scope `json:"scope"`
}
type receipt struct {
	Snapshot string `json:"snapshot"`
}

var ErrTooManyRows = fmt.Errorf("selection: row limit exceeded: %w", a2a.ErrResultLimit)

// Skill serializes publication for one watch. A cancelled or failed refresh
// leaves the previous manifest available to the next invocation.
func Skill(watch *semantic.Watch, archive evidence.Archive, scope evidence.Scope, maxRows int) (a2a.Skill, error) {
	if watch == nil || archive == nil || scope.Name == "" || scope.From >= scope.Until || maxRows < 1 {
		return a2a.Skill{}, evidence.ErrInvalid
	}
	gate := make(chan struct{}, 1)
	var last *evidence.Snapshot
	var published []evidence.Ref
	var committed semantic.WatchStamp
	return a2a.Skill{ID: SkillID, Name: "Refresh selection", Description: "Refresh the configured selection for a fixed evidence scope. Returns a snapshot reference.", Tags: []string{"semantic", "evidence"},
		Run: func(ctx context.Context, raw json.RawMessage) (any, error) {
			var req request
			if json.Unmarshal(raw, &req) != nil || req.Scope != scope {
				return nil, a2a.ErrInvalidInput
			}
			select {
			case gate <- struct{}{}:
				defer func() { <-gate }()
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			source, stamp, _, err := watch.ReadSince(ctx, "selection", maxRows, committed)
			if errors.Is(err, semantic.ErrRowLimit) {
				return nil, ErrTooManyRows
			}
			if err != nil {
				return nil, err
			}
			// Another consumer may have refreshed this watch, or a previous
			// publication may have failed. Only our committed stamp can
			// authorize reuse without a full comparison of the ordered pins.
			if last != nil && (stamp.Same(committed) || slices.Equal(source.Refs, published)) {
				committed = stamp
				return receipt{last.ID()}, ctx.Err()
			}
			refs, err := json.Marshal(source.Refs)
			if err != nil {
				return nil, err
			}
			source.Position = temporal.HashPayload(refs)
			var next *evidence.Snapshot
			if last == nil {
				next, err = evidence.Capture(ctx, archive, scope, source)
			} else {
				next, err = last.Advance(ctx, archive, source)
			}
			if err != nil {
				return nil, err
			}
			committed = stamp
			published = source.Refs
			last = next
			return receipt{next.ID()}, nil
		}}, nil
}

// Refresh resolves the response in a trusted archive, checking both source
// and scope. A filtered selection cannot certify absence in the whole source.
func Refresh(ctx context.Context, client *http.Client, url string, archive evidence.Reader, scope evidence.Scope, source string) (*evidence.Snapshot, error) {
	if archive == nil || source == "" {
		return nil, evidence.ErrInvalid
	}
	var reply receipt
	if err := a2a.Call(ctx, client, url, SkillID, request{scope}, &reply); err != nil {
		if errors.Is(err, a2a.ErrResultLimit) {
			return nil, ErrTooManyRows
		}
		return nil, err
	}
	s, err := evidence.Open(ctx, archive, reply.Snapshot)
	if err != nil {
		return nil, err
	}
	views := s.Sources()
	v, ok := views[source]
	if s.Scope() != scope || len(views) != 1 || !ok || v.Complete() {
		return nil, evidence.ErrEvidence
	}
	return s, nil
}
