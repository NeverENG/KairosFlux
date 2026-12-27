package changes

import (
	"context"
	"crypto/rand"
	"errors"
	"net/http"

	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/profile"
	"github.com/ChronoBrew/KairosFlux/profile/attribution"
)

const (
	pageSize = 256
	// Avoid repeated copies of a large batch. A peer-supplied total must
	// never cause an unbounded speculative allocation on the first page.
	maxReserve = 16 << 10
)

type position struct {
	Offset int `json:"offset"`
	Total  int `json:"total"`
}

type pageReply struct {
	response
	Position *position `json:"position,omitempty"`
	Continue string    `json:"continue,omitempty"`
}

// One sequence per subscription. Retain only the boundaries and opaque
// continuation handles, so retries of an earlier page can safely overlap.
type pageSeries struct {
	seq     uint64
	id      string
	total   int
	cursors map[string]*boundary
}

type boundary struct {
	offset int
	next   string
}

func (s *subscription) page(ctx context.Context, token string) (pageReply, error) {
	var out pageReply
	out.Subscription = s.name
	var start int
	if token != "" {
		if s.pages == nil || s.pages.cursors[token] == nil {
			return out, a2a.ErrInvalidInput
		}
		start = s.pages.cursors[token].offset
	}
	d, total, err := s.reader.NextRange(ctx, s.name, start, pageSize)
	if errors.Is(err, profile.ErrInvalidInput) {
		return out, a2a.ErrInvalidInput
	}
	if err != nil {
		return out, err
	}
	if d == nil {
		s.pages = nil
		if token != "" {
			return out, a2a.ErrInvalidInput
		}
		out.CaughtUp = true
		return out, nil
	}
	if total > s.limit {
		return out, a2a.ErrResultLimit
	}
	p := s.pages
	if p == nil || p.seq != d.Sequence() || p.id != d.Checkpoint() || p.total != total {
		if token != "" {
			return out, a2a.ErrInvalidInput
		}
		p = &pageSeries{seq: d.Sequence(), id: d.Checkpoint(), total: total, cursors: map[string]*boundary{"": {}}}
		s.pages = p
	}
	// Variable-length and escaped aliases may put a full page over the wire
	// budget. A single oversized alias fails the batch without a receipt.
	for {
		out.Batch, err = project(ctx, s.name, d, pageSize)
		if !errors.Is(err, a2a.ErrResultLimit) || len(d.Changed) <= 1 {
			break
		}
		d.Changed = d.Changed[:len(d.Changed)/2]
	}
	if err != nil {
		return out, err
	}
	out.Position = &position{start, total}
	end := start + len(out.Batch.Changes)
	if end == total {
		out.Receipt = s.hold(d)
	} else {
		current := p.cursors[token]
		if current.next == "" {
			current.next = rand.Text()
			p.cursors[current.next] = &boundary{offset: end}
		}
		out.Continue = current.next
	}
	return out, ctx.Err()
}

// appendTo checks the whole envelope before admitting a page. Each
// non-final page must make progress. The first error discards the batch.
func (page pageReply) appendTo(b *Batch, total, limit int) (int, error) {
	part, pos := page.Batch, page.Position
	if part == nil || pos == nil || part.Subscription != b.Subscription || part.Sequence == 0 || len(part.Checkpoint) != 64 || part.Changes == nil {
		return 0, attribution.ErrFeed
	}
	n := len(part.Changes)
	if pos.Offset != len(b.Changes) || pos.Total < pos.Offset || n > pageSize || n > pos.Total-pos.Offset || n == 0 && pos.Total != 0 {
		return 0, attribution.ErrFeed
	}
	if pos.Total > limit {
		return 0, a2a.ErrResultLimit
	}
	if b.Sequence == 0 {
		b.Sequence, b.Checkpoint, total = part.Sequence, part.Checkpoint, pos.Total
		b.Changes = make([]Change, 0, min(total, maxReserve))
	} else if part.Sequence != b.Sequence || part.Checkpoint != b.Checkpoint || pos.Total != total {
		return 0, attribution.ErrFeed
	}
	for _, c := range part.Changes {
		if !c.valid() || len(b.Changes) > 0 && b.Changes[len(b.Changes)-1].Alias >= c.Alias {
			return 0, attribution.ErrFeed
		}
		b.Changes = append(b.Changes, c)
	}
	return total, nil
}

// NextPaged assembles a complete transition before exposing any changes or
// the acknowledgement. A failed call can be restarted at the first page.
// maxChanges independently bounds the number of changes accepted locally.
func NextPaged(ctx context.Context, client *http.Client, url, subscription string, maxChanges int) (*Delivery, error) {
	if !validName(subscription) || maxChanges <= 0 {
		return nil, a2a.ErrInvalidInput
	}
	q := request{Subscription: subscription, Action: "page"}
	b := Batch{Subscription: subscription}
	var total int
	for {
		var page pageReply
		if err := a2a.Call(ctx, client, url, SkillID, q, &page); err != nil {
			return nil, err
		}
		if page.Subscription != subscription {
			return nil, attribution.ErrFeed
		}
		if page.CaughtUp {
			if q.Continue != "" || page.Batch != nil || page.Position != nil || page.Continue != "" || page.Receipt != "" {
				return nil, attribution.ErrFeed
			}
			return nil, nil
		}
		var err error
		total, err = page.appendTo(&b, total, maxChanges)
		if err != nil {
			return nil, err
		}
		if len(b.Changes) == total {
			if page.Continue != "" || page.Receipt == "" {
				return nil, attribution.ErrFeed
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return &Delivery{Batch: b, client: client, url: url, ack: request{Subscription: subscription, Action: "ack", Receipt: page.Receipt}}, nil
		}
		if page.Continue == "" || page.Continue == q.Continue || page.Receipt != "" {
			return nil, attribution.ErrFeed
		}
		q.Continue = page.Continue
	}
}
