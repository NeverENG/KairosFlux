package identity

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

const DescribeID = "kairosflux.identity.describe.v1"

// Publish makes discovery opt-in. Existing inquiry-only servers reveal no
// family names or study IDs on their agent card.
func Publish(ctx context.Context, s semantic.Study, p semantic.Predicate) ([]a2a.Skill, error) {
	c, err := s.Offer(ctx, p)
	if err != nil {
		return nil, err
	}
	describe := a2a.Skill{ID: DescribeID, Name: "Describe identity evidence", Description: "Return the authorized role, sources, scope and immutable study ID.", Tags: []string{"identity", "capability"},
		Run: func(ctx context.Context, _ json.RawMessage) (any, error) { return c, ctx.Err() }}
	return []a2a.Skill{serve(s, p.Left, p.Right, c.StudyID), describe}, nil
}

// Discover binds both the network origin and the evidence store locally.
// The caller must authorize the returned role and domain before planning.
func Discover(ctx context.Context, client *http.Client, url string, m semantic.Model, archive evidence.Archive) (semantic.Provider, error) {
	skills, err := a2a.Discover(ctx, client, url)
	if err != nil {
		return semantic.Provider{}, err
	}
	ids := map[string]bool{}
	for _, s := range skills {
		ids[s.ID] = true
	}
	if !ids[DescribeID] || !ids[SkillID] {
		return semantic.Provider{}, semantic.ErrUnverified
	}
	var c semantic.Capability
	if err := a2a.Call(ctx, client, url, DescribeID, struct{}{}, &c); err != nil {
		return semantic.Provider{}, err
	}
	if !c.Valid() || c.Revision != m.Revision || archive == nil {
		return semantic.Provider{}, semantic.ErrCutMismatch
	}
	return semantic.Provider{Capability: c, Ask: Remote(client, url, m, archive)}, nil
}
