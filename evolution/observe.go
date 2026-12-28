// Package evolution follows published versions. Notifications are hints;
// durable cursors, never channel contents, determine which work remains.
package evolution

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/ChronoBrew/KairosFlux/evidence"
)

// Signal reserves one queue slot. Notify never calls application code.
type Signal struct {
	ready  chan<- *Signal
	index  int
	queued atomic.Bool
}

func (s *Signal) Notify() {
	if s != nil && s.ready != nil && s.queued.CompareAndSwap(false, true) {
		s.ready <- s
	}
}

// Hub is the zero-value registry of one local writer.
type Hub struct {
	active atomic.Bool
	mu     sync.RWMutex
	byKey  map[route]map[*Signal]struct{}
	widths map[int]int
}

type route struct {
	key    string
	all    bool
	prefix bool
}

// PublicationSource wakes continuous queries after any committed version.
// The notification carries no key or payload. Each query rechecks its own index.
type PublicationSource interface {
	WatchPublications(*Signal) func()
}

func (h *Hub) WatchPublications(s *Signal) func() {
	return h.watch(route{all: true}, s)
}

func (h *Hub) WatchVersion(key string, s *Signal) func() {
	return h.watch(route{key: key}, s)
}

// WatchPrefix wakes only for logical keys in this partition. Dispatch
// costs one lookup per distinct registered width, independent of tenant count.
func (h *Hub) WatchPrefix(prefix string, s *Signal) func() {
	return h.watch(route{key: prefix, prefix: true}, s)
}

func (h *Hub) watch(key route, s *Signal) func() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.byKey == nil {
		h.byKey = make(map[route]map[*Signal]struct{})
	}
	if h.byKey[key] == nil {
		h.byKey[key] = make(map[*Signal]struct{})
		if key.prefix {
			if h.widths == nil {
				h.widths = map[int]int{}
			}
			h.widths[len(key.key)]++
		}
	}
	h.byKey[key][s] = struct{}{}
	h.active.Store(true)
	return func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		delete(h.byKey[key], s)
		if set := h.byKey[key]; set != nil && len(set) == 0 {
			if key.prefix {
				n := len(key.key)
				h.widths[n]--
				if h.widths[n] == 0 {
					delete(h.widths, n)
				}
			}
			delete(h.byKey, key)
		}
		h.active.Store(len(h.byKey) > 0)
	}
}

func (h *Hub) Published(key string) {
	if !h.active.Load() {
		return
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	for width := range h.widths {
		if width <= len(key) {
			for s := range h.byKey[route{key: key[:width], prefix: true}] {
				s.Notify()
			}
		}
	}
	for s := range h.byKey[route{all: true}] {
		s.Notify()
	}
	for s := range h.byKey[route{key: key}] {
		s.Notify()
	}
}

type Source interface {
	evidence.Reader
	CurrentVersion(string) (evidence.Version, bool, error)
	WatchVersion(string, *Signal) func()
}

type Key struct {
	Store Source
	Name  string
}

// Observe subscribes before the initial read. Changes during a callback
// schedule another pass. At most one pending pass per key, no polling.
func Observe(ctx context.Context, keys []Key, visit func(context.Context, int) error) error {
	if visit == nil {
		return evidence.ErrInvalid
	}
	for _, key := range keys {
		if key.Store == nil || key.Name == "" {
			return evidence.ErrInvalid
		}
	}
	register := func(i int, s *Signal) func() { return keys[i].Store.WatchVersion(keys[i].Name, s) }
	return observe(ctx, len(keys), register, func(ctx context.Context, indices []int) error {
		for _, i := range indices {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := visit(ctx, i); err != nil {
				return err
			}
		}
		return nil
	})
}

// ObservePublications observes independent databases without enumerating
// logical keys. The callback borrows the indices already pending at dispatch.
// Its first batch includes all sources. Later arrivals queue for the next pass.
func ObservePublications(ctx context.Context, sources []PublicationSource, visit func(context.Context, []int) error) error {
	for _, src := range sources {
		if src == nil {
			return evidence.ErrInvalid
		}
	}
	return observe(ctx, len(sources), func(i int, s *Signal) func() { return sources[i].WatchPublications(s) }, visit)
}

func observe(ctx context.Context, n int, register func(int, *Signal) func(), visit func(context.Context, []int) error) error {
	if n == 0 || visit == nil {
		return evidence.ErrInvalid
	}
	ready := make(chan *Signal, n)
	for i := range n {
		s := &Signal{index: i, ready: ready}
		defer register(i, s)()
		s.Notify()
	}
	indices := make([]int, 0, n)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case s := <-ready:
			// Sample once, before releasing the first slot. Even a hot
			// source cannot extend this batch or occur twice in it.
			pending := len(ready)
			indices = append(indices[:0], s.index)
			s.queued.Store(false)
			for range pending {
				next := <-ready
				indices = append(indices, next.index)
				next.queued.Store(false)
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := visit(ctx, indices); err != nil {
				return err
			}
		}
	}
}
