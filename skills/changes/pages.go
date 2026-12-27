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

// Keep only the last alias across pages. The same validation gates both
// the in-memory client and the durable inbox.
type progress struct {
	seq         uint64
	id, last    string
	total, seen int
}

func (p *progress) accept(page pageReply, q request, limit int) error {
	part, pos := page.Batch, page.Position
	if part == nil || pos == nil || part.Subscription != q.Subscription || part.Sequence == 0 || len(part.Checkpoint) != 64 || part.Changes == nil {
		return attribution.ErrFeed
	}
	n := len(part.Changes)
	if pos.Offset != p.seen || pos.Total < p.seen || n > pageSize || n > pos.Total-p.seen || n == 0 && pos.Total != 0 {
		return attribution.ErrFeed
	}
	if pos.Total > limit {
		return a2a.ErrResultLimit
	}
	if p.seq == 0 {
		p.seq, p.id, p.total = part.Sequence, part.Checkpoint, pos.Total
	} else if part.Sequence != p.seq || part.Checkpoint != p.id || pos.Total != p.total {
		return attribution.ErrFeed
	}
	for _, c := range part.Changes {
		if !c.valid() || p.last >= c.Alias {
			return attribution.ErrFeed
		}
		p.last = c.Alias
	}
	p.seen += n
	if p.seen == p.total {
		if page.Continue != "" || page.Receipt == "" {
			return attribution.ErrFeed
		}
	} else if page.Continue == "" || page.Continue == q.Continue || page.Receipt != "" {
		return attribution.ErrFeed
	}
	return nil
}

// NextPaged assembles a complete transition before exposing any changes or
// the acknowledgement. A failed call can be restarted at the first page.
// maxChanges independently bounds the number of changes accepted locally.
func NextPaged(ctx context.Context, client *http.Client, url, subscription string, maxChanges int) (*Delivery, error) {
	var changes []Change
	d, err := receive(ctx, client, url, subscription, maxChanges, func(rows []Change, total int) error {
		if changes == nil {
			changes = make([]Change, 0, min(total, maxReserve))
		}
		changes = append(changes, rows...)
		return nil
	})
	if d != nil {
		d.Changes = changes
	}
	return d, err
}

// stage may see a prefix. Only publish after a complete delivery.
func receive(ctx context.Context, client *http.Client, url, subscription string, maxChanges int, stage func([]Change, int) error) (*Delivery, error) {
	if !validName(subscription) || maxChanges <= 0 {
		return nil, a2a.ErrInvalidInput
	}
	q := request{Subscription: subscription, Action: "page"}
	var p progress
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
		if err := p.accept(page, q, maxChanges); err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := stage(page.Batch.Changes, p.total); err != nil {
			return nil, err
		}
		if p.seen == p.total {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			b := Batch{Subscription: subscription, Sequence: p.seq, Checkpoint: p.id}
			return &Delivery{Batch: b, client: client, url: url, ack: request{Subscription: subscription, Action: "ack", Receipt: page.Receipt}}, nil
		}
		q.Continue = page.Continue
	}
}
