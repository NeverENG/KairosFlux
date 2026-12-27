package attribution

import (
	"context"
	"maps"
	"slices"
	"sync"

	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/profile"
)

// FeedReader shares verified work within one authorization scope.
// Consumer positions and acknowledgements are never shared.
type FeedReader struct {
	feed  Feed
	group *readGroup
}

// Bound archive calls that cannot be interrupted mid-read, even when
// every waiter times out and a replacement is requested.
const maxActiveRestores = 8

type readGroup struct {
	slots   chan struct{}
	access  context.Context
	load    func(context.Context, publication) (*Delivery, error)
	mu      sync.Mutex
	pending map[publication]*flight
}

type flight struct {
	done    chan struct{}
	cancel  context.CancelFunc
	waiters int
	result  *Delivery
	err     error
}

// Bind fixes one feed, archive set and rule set for the lifetime of access.
// Cancel access before changing permissions. Use separate readers across
// authorization boundaries. Archives and callbacks must support concurrency.
func (f Feed) Bind(access context.Context, b Bindings, rules ...dependency.Rule) *FeedReader {
	return f.bind(access, nil, b, rules)
}

func (f Feed) bind(access context.Context, window *recentPair, b Bindings, rules []dependency.Rule) *FeedReader {
	b.Studies = maps.Clone(b.Studies)
	b.Definition.Steps = slices.Clone(b.Definition.Steps)
	rules = slices.Clone(rules)
	return &FeedReader{feed: f, group: &readGroup{
		access: access, slots: make(chan struct{}, maxActiveRestores), pending: make(map[publication]*flight),
		load: func(ctx context.Context, p publication) (*Delivery, error) {
			return f.resolve(ctx, p, b, rules, window)
		},
	}}
}

// Next follows Feed.Next. Cancelling this call only detaches this waiter.
func (r *FeedReader) Next(ctx context.Context, consumer string) (*Delivery, error) {
	if r == nil || r.group == nil || r.group.access == nil {
		return nil, profile.ErrInvalidInput
	}
	if err := r.group.access.Err(); err != nil {
		return nil, err
	}
	d, err := r.feed.next(ctx, consumer, r.group.read)
	if revoked := r.group.access.Err(); revoked != nil {
		return nil, revoked
	}
	if d != nil {
		d.access = r.group.access
	}
	return d, err
}

func (g *readGroup) read(ctx context.Context, p publication) (*Delivery, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	g.mu.Lock()
	if err := g.access.Err(); err != nil {
		g.mu.Unlock()
		return nil, err
	}
	task := g.pending[p]
	if task == nil {
		worker, cancel := context.WithCancel(g.access)
		task = &flight{done: make(chan struct{}), cancel: cancel}
		g.pending[p] = task
		go g.run(worker, p, task)
	}
	task.waiters++
	g.mu.Unlock()

	select {
	case <-task.done:
	case <-ctx.Done():
	case <-g.access.Done():
	}
	g.mu.Lock()
	task.waiters--
	if task.waiters == 0 && g.pending[p] == task {
		delete(g.pending, p)
		task.cancel()
	}
	g.mu.Unlock()
	if err := g.access.Err(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if task.err != nil {
		return nil, task.err
	}
	d := task.result
	tracker := *d.Tracker
	// Isolate even a caller replacing the exported Graph value in place.
	if tracker.graph != nil {
		graph := *tracker.graph
		tracker.graph = &graph
	}
	return &Delivery{Tracker: &tracker, Changed: slices.Clone(d.Changed), Withdrawn: maps.Clone(d.Withdrawn)}, nil
}

func (g *readGroup) run(ctx context.Context, p publication, task *flight) {
	defer task.cancel()
	select {
	case g.slots <- struct{}{}:
		if task.err = ctx.Err(); task.err == nil {
			task.result, task.err = g.load(ctx, p)
		}
		<-g.slots
	case <-ctx.Done():
		task.err = ctx.Err()
	}
	g.mu.Lock()
	// A blocked archive read may finish after all waiters left and a
	// replacement started. Never evict the replacement or retain results.
	if g.pending[p] == task {
		delete(g.pending, p)
	}
	close(task.done)
	g.mu.Unlock()
}
