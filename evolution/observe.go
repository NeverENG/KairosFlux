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
	byKey  map[string]map[*Signal]struct{}
}

func (h *Hub) WatchVersion(key string, s *Signal) func() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.byKey == nil {
		h.byKey = make(map[string]map[*Signal]struct{})
	}
	if h.byKey[key] == nil {
		h.byKey[key] = make(map[*Signal]struct{})
	}
	h.byKey[key][s] = struct{}{}
	h.active.Store(true)
	return func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		delete(h.byKey[key], s)
		if len(h.byKey[key]) == 0 {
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
	for s := range h.byKey[key] {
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
	if len(keys) == 0 || visit == nil {
		return evidence.ErrInvalid
	}
	ready := make(chan *Signal, len(keys))
	for i, key := range keys {
		if key.Store == nil || key.Name == "" {
			return evidence.ErrInvalid
		}
		s := &Signal{index: i, ready: ready}
		defer key.Store.WatchVersion(key.Name, s)()
		s.Notify()
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case s := <-ready:
			s.queued.Store(false)
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := visit(ctx, s.index); err != nil {
				return err
			}
		}
	}
}
