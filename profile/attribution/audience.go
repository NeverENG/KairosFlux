package attribution

import (
	"context"
	"unicode/utf8"

	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/profile"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

// Audience expands one role and object over the authorized endpoint family.
// Alias supplies the stable name safe to share with subscribers. Track fixes the
// resulting queries at seed time. Use Roster.Track for growing membership.
type Audience struct {
	Role   semantic.Predicate
	Object string
	Limit  int
	Alias  func(evidence.Ref) string
}

func (a Audience) Queries(ctx context.Context, o semantic.Ontology) (map[string]Query, error) {
	if !validRole(a.Role) || !utf8.ValidString(a.Object) || a.Alias == nil || a.Limit <= 0 {
		return nil, profile.ErrInvalidInput
	}
	members, err := o.Members(ctx, a.Role.Left, a.Limit)
	if err != nil {
		return nil, err
	}
	queries := make(map[string]Query, len(members))
	for _, pin := range members {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		name := a.Alias(pin)
		if _, duplicate := queries[name]; duplicate || name == "" || !utf8.ValidString(name) {
			return nil, profile.ErrInvalidInput
		}
		queries[name] = Query{Predicate: a.Role, Key: pin.Key, Object: a.Object}
	}
	return queries, nil
}
