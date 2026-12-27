package attribution

import (
	"context"
	"sync"
	"weak"

	"github.com/ChronoBrew/KairosFlux/dependency"
)

// BindRecent is Bind with one verified transition retained per reader.
// Adjacent transitions can reuse an endpoint in either direction. Use it
// only when the two immutable trackers fit in memory and remain authorized
// until access is cancelled. Bind always reopens non-overlapping requests.
func (f Feed) BindRecent(access context.Context, b Bindings, rules ...dependency.Rule) *FeedReader {
	return f.bind(access, newRecentPair(access), b, rules)
}

func newRecentPair(access context.Context) *recentPair {
	w := new(recentPair)
	if access != nil {
		// Do not let a long-lived parent keep an abandoned reader's views alive.
		ref := weak.Make(w)
		context.AfterFunc(access, func() {
			if w := ref.Value(); w != nil {
				w.mu.Lock()
				w.closed = true
				w.last = transition{}
				w.mu.Unlock()
			}
		})
	}
	return w
}

// The key includes both endpoints and the exact contract. No consumer,
// sequence, acknowledgement or authorization crosses into this window.
type transition struct {
	key      publication
	previous *Tracker
	result   *Delivery
}

type recentPair struct {
	mu     sync.Mutex
	closed bool
	last   transition
}

func (w *recentPair) snapshot() transition {
	if w == nil {
		return transition{}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.last
}

func (w *recentPair) remember(ctx context.Context, t transition) {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.closed && ctx.Err() == nil {
		w.last = t
	}
}

func (t transition) lookup(contract, id string) *Tracker {
	if t.result == nil || contract != t.key.Contract {
		return nil
	}
	switch id {
	case t.key.Checkpoint:
		return t.result.Tracker
	case t.key.Previous:
		return t.previous
	}
	return nil
}
