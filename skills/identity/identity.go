// Package identity exchanges references to approved semantic studies. The
// requester must have independent read access to a trusted evidence archive.
package identity

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

const SkillID = "kairosflux.identity.inquire.v1"

type answer struct {
	Inquiry semantic.Inquiry `json:"inquiry"`
	Study   string           `json:"study"`
}

// Skill serves exactly one authorized family pair and one immutable checkpoint.
// No request-controlled archive keys or URLs are opened by the server.
func Skill(ctx context.Context, s semantic.Study, left, right semantic.Family) (a2a.Skill, error) {
	paths, err := s.Concepts(ctx, left, right)
	if err != nil {
		return a2a.Skill{}, err
	}
	if len(paths) == 0 {
		return a2a.Skill{}, semantic.ErrUnverified
	}
	id, err := s.Save(ctx)
	if err != nil {
		return a2a.Skill{}, err
	}
	return serve(s, left, right, id), nil
}

func serve(s semantic.Study, left, right semantic.Family, id string) a2a.Skill {
	return a2a.Skill{ID: SkillID, Name: "Identity evidence", Description: "Request a pinned cross-source study for a family pair, scope, revision and bridge cursor.", Tags: []string{"semantic", "identity", "evidence"},
		Run: func(ctx context.Context, raw json.RawMessage) (any, error) {
			var q semantic.Inquiry
			if json.Unmarshal(raw, &q) != nil || q.Left != left || q.Right != right || !q.Accepts(s) {
				return nil, a2a.ErrInvalidInput
			}
			return answer{q, id}, ctx.Err()
		}}
}

// Remote resolves the returned ID against a caller-selected archive. The
// kernel checks the actual studies again when comparing their bindings.
func Remote(client *http.Client, url string, m semantic.Model, archive evidence.Archive) func(context.Context, semantic.Inquiry) (semantic.Study, error) {
	return func(ctx context.Context, q semantic.Inquiry) (semantic.Study, error) {
		var result answer
		if err := a2a.Call(ctx, client, url, SkillID, q, &result); err != nil {
			return semantic.Study{}, err
		}
		if result.Inquiry != q {
			return semantic.Study{}, semantic.ErrCutMismatch
		}
		s, err := m.Open(ctx, archive, result.Study)
		if err != nil {
			return semantic.Study{}, err
		}
		if !q.Accepts(s) {
			return semantic.Study{}, semantic.ErrCutMismatch
		}
		return s, nil
	}
}
