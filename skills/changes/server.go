package changes

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"

	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/profile"
	"github.com/ChronoBrew/KairosFlux/profile/attribution"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

type subscription struct {
	pages   *pageSeries
	name    string
	reader  *attribution.FeedReader
	limit   int
	gate    chan struct{}
	held    *attribution.Delivery
	receipt string
}

// Skill owns one consumer cursor. Use a stable, globally unique subscription
// name and a dedicated authenticated handler per consumer. A restart discards
// outstanding receipts, never the journal. Poll again after a lost response.
func Skill(reader *attribution.FeedReader, subscriptionName string, maxChanges int) (a2a.Skill, error) {
	if reader == nil || !validName(subscriptionName) || maxChanges <= 0 {
		return a2a.Skill{}, a2a.ErrInvalidInput
	}
	s := &subscription{name: subscriptionName, reader: reader, limit: maxChanges, gate: make(chan struct{}, 1)}
	return a2a.Skill{
		ID: SkillID, Name: "Profile changes",
		Description: "Read or acknowledge the next authorized profile transition.",
		Tags:        []string{"profile", "changes"}, Run: s.run,
	}, nil
}

func (s *subscription) run(ctx context.Context, raw json.RawMessage) (any, error) {
	var q request
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if dec.Decode(&q) != nil || q.Subscription != s.name {
		return nil, a2a.ErrInvalidInput
	}
	select {
	case s.gate <- struct{}{}:
		defer func() { <-s.gate }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	switch {
	case q.Action == "page" && q.Receipt == "":
		return s.page(ctx, q.Continue)
	case q.Action == "next" && q.Receipt == "" && q.Continue == "":
		return s.next(ctx)
	case q.Action == "ack" && q.Receipt != "" && q.Continue == "":
		return s.ack(ctx, q.Receipt)
	default:
		return nil, a2a.ErrInvalidInput
	}
}

func (s *subscription) ack(ctx context.Context, receipt string) (confirmation, error) {
	advanced := false
	if s.held != nil && receipt == s.receipt {
		var err error
		advanced, err = s.held.Ack(ctx)
		if err != nil {
			return confirmation{}, err
		}
		s.receipt, s.held, s.pages = "", nil, nil
	}
	return confirmation{&advanced}, nil
}

func (s *subscription) next(ctx context.Context) (response, error) {
	d, err := s.reader.Next(ctx, s.name)
	if err != nil {
		return response{}, err
	}
	out := response{Subscription: s.name}
	if d == nil {
		s.receipt, s.held, s.pages = "", nil, nil
		out.CaughtUp = true
		return out, nil
	}
	out.Batch, err = project(ctx, s.name, d, s.limit)
	if err != nil {
		return response{}, err
	}
	out.Receipt = s.hold(d)
	return out, ctx.Err()
}

func (s *subscription) hold(d *attribution.Delivery) string {
	// Keep just the cursor CAS, never the restored graph. A retry of the
	// same transition must not invalidate a concurrent reader's receipt.
	if s.held == nil || s.held.Sequence() != d.Sequence() || s.held.Checkpoint() != d.Checkpoint() {
		s.receipt = rand.Text()
		d.Changed, d.Withdrawn, d.Tracker = nil, nil, nil
		s.held = d
	}
	return s.receipt
}

// Reserve space for the A2A envelope under the client's 64 KiB cap.
const maxBatchBytes = 56 << 10

func project(ctx context.Context, name string, d *attribution.Delivery, limit int) (*Batch, error) {
	// Even an empty alias and state require more than 20 JSON bytes.
	if len(d.Changed) > limit || len(d.Changed) > maxBatchBytes/20 {
		return nil, a2a.ErrResultLimit
	}
	b := &Batch{Subscription: name, Sequence: d.Sequence(), Checkpoint: d.Checkpoint(), Changes: make([]Change, 0, len(d.Changed))}
	remaining := maxBatchBytes
	for _, alias := range d.Changed {
		remaining -= len(alias)
		if remaining < 0 {
			return nil, a2a.ErrResultLimit
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		field := func(k string) string { raw, _ := d.Tracker.Graph().Projected(alias, k); return string(raw) }
		c := Change{
			Alias: alias, State: semantic.IdentityState(field("state")),
			Value: profile.Truth(field("value")), Complete: field("complete") == "true",
			Proof: field("proof"), Withdrawn: d.Withdrawn[alias],
		}
		if !c.valid() {
			return nil, attribution.ErrFeed
		}
		b.Changes = append(b.Changes, c)
	}
	// Include escaping and all field names in the final check.
	data, err := json.Marshal(b)
	if err != nil {
		return nil, err
	}
	if len(data) > maxBatchBytes {
		return nil, a2a.ErrResultLimit
	}
	return b, nil
}
