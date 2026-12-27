// Package changes delivers an operator-bound attribution subscription over
// A2A. Protect the endpoint with the consumer's authentication and transport.
// Subscription names are routing checks, not credentials.
package changes

import (
	"context"
	"net/http"
	"unicode/utf8"

	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/profile"
	"github.com/ChronoBrew/KairosFlux/profile/attribution"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

const SkillID = "kairosflux.attribution.changes.v1"

// Change deliberately omits source keys, target accounts and raw evidence.
// A missing Value means blocked attribution. Unknown is an attributed answer.
type Change struct {
	Alias     string                 `json:"alias"`
	State     semantic.IdentityState `json:"state"`
	Value     profile.Truth          `json:"value,omitempty"`
	Complete  bool                   `json:"complete,omitempty"`
	Proof     string                 `json:"proof,omitempty"`
	Withdrawn string                 `json:"withdrawn,omitempty"`
}

func (c Change) valid() bool {
	if c.Alias == "" || (c.Withdrawn != "" && len(c.Withdrawn) != 64) {
		return false
	}
	switch c.State {
	case semantic.Pending, semantic.Conflicting:
		return c.Value == "" && !c.Complete && c.Proof == ""
	case semantic.Corroborated:
		return len(c.Proof) == 64 && (c.Value == profile.True || c.Value == profile.False || c.Value == profile.Unknown)
	}
	return false
}

type Batch struct {
	Subscription string   `json:"subscription"`
	Sequence     uint64   `json:"sequence,string"`
	Checkpoint   string   `json:"checkpoint"`
	Changes      []Change `json:"changes"`
}

type request struct {
	Continue     string `json:"continue,omitempty"`
	Subscription string `json:"subscription"`
	Action       string `json:"action"`
	Receipt      string `json:"receipt,omitempty"`
}
type response struct {
	Subscription string `json:"subscription"`
	CaughtUp     bool   `json:"caughtUp"`
	Batch        *Batch `json:"batch"`
	Receipt      string `json:"receipt,omitempty"`
}
type confirmation struct {
	Advanced *bool `json:"advanced"`
}

func validName(s string) bool { return s != "" && len(s) <= 256 && utf8.ValidString(s) }

// Delivery carries one complete change set. Only call Ack after applying
// it durably, using (Subscription, Sequence) as the idempotency key.
type Delivery struct {
	Batch
	client *http.Client
	url    string
	ack    request
}

// Next returns nil when caught up. A repeated batch can have a new receipt
// after restart even though its durable sequence and checkpoint are unchanged.
func Next(ctx context.Context, client *http.Client, url, subscription string) (*Delivery, error) {
	if !validName(subscription) {
		return nil, a2a.ErrInvalidInput
	}
	var out response
	if err := a2a.Call(ctx, client, url, SkillID, request{Subscription: subscription, Action: "next"}, &out); err != nil {
		return nil, err
	}
	if out.Subscription != subscription {
		return nil, attribution.ErrFeed
	}
	b := out.Batch
	if out.CaughtUp && b == nil && out.Receipt == "" {
		return nil, nil
	}
	if out.CaughtUp || b == nil || b.Subscription != subscription || b.Sequence == 0 || len(b.Checkpoint) != 64 || b.Changes == nil || out.Receipt == "" {
		return nil, attribution.ErrFeed
	}
	for i, c := range b.Changes {
		if !c.valid() || i > 0 && b.Changes[i-1].Alias >= c.Alias {
			return nil, attribution.ErrFeed
		}
	}
	return &Delivery{Batch: *b, client: client, url: url, ack: request{Subscription: subscription, Action: "ack", Receipt: out.Receipt}}, nil
}

// Ack returns false for a duplicate or expired receipt. Re-read the cursor
// on an ambiguous network outcome. Never assume that a timeout rolled back.
func (d *Delivery) Ack(ctx context.Context) (bool, error) {
	if d == nil || d.client == nil {
		return false, a2a.ErrInvalidInput
	}
	var c confirmation
	if err := a2a.Call(ctx, d.client, d.url, SkillID, d.ack, &c); err != nil {
		return false, err
	}
	if c.Advanced == nil {
		return false, attribution.ErrFeed
	}
	return *c.Advanced, nil
}
