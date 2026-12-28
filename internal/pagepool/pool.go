// Package pagepool shares immutable decoded objects across archive readers.
// A handle identifies an ownership domain, never a database snapshot.
package pagepool

import (
	"container/list"
	"context"
	"hash/maphash"
	"strings"
	"sync"
	"sync/atomic"
)

type Handle struct {
	Pool  *Pool
	Scope string
}
type Source interface{ SemanticPages() Handle }

func From(reader any) Handle {
	if s, ok := reader.(Source); ok {
		return s.SemanticPages()
	}
	return Handle{}
}

type Stats struct {
	Budget, Resident, Protected                                                int64
	Entries, Hits, Loads, Joined, Evictions, Bypassed, Invalidated, Prefetched uint64
}

type Pool struct {
	seed       maphash.Seed
	shards     []shard
	loads      chan struct{}
	ahead      chan struct{}
	prefetched atomic.Uint64
}
type key struct{ scope, id, kind string }
type item struct {
	key    key
	value  any
	weight int64
	hot    bool
}
type flight struct {
	done  chan struct{}
	value any
	err   error
}
type shard struct {
	mu                   sync.Mutex
	entries              map[key]*list.Element
	pending              map[key]*flight
	probation, protected list.List
	stats                Stats
}

// New bounds retained weight, not the Go heap. Demand and lookahead use
// separate permits so speculative work cannot consume every loader slot.
func New(bytes int64) *Pool {
	if bytes <= 0 {
		return nil
	}
	n := int(min(16, max(1, bytes/(128<<10))))
	p := &Pool{seed: maphash.MakeSeed(), shards: make([]shard, n), loads: make(chan struct{}, 32), ahead: make(chan struct{}, 4)}
	for i := range p.shards {
		s := &p.shards[i]
		s.stats.Budget = bytes / int64(n)
		if int64(i) < bytes%int64(n) {
			s.stats.Budget++
		}
		s.entries = make(map[key]*list.Element)
		s.pending = make(map[key]*flight)
	}
	return p
}
func (p *Pool) partition(id string) *shard {
	return &p.shards[maphash.String(p.seed, id)%uint64(len(p.shards))]
}
func (s *shard) touch(el *list.Element) any {
	it := el.Value.(*item)
	s.stats.Hits++
	if it.hot {
		s.protected.MoveToFront(el)
		return it.value
	}
	s.probation.Remove(el)
	it.hot = true
	s.entries[it.key] = s.protected.PushFront(it)
	s.stats.Protected += it.weight
	// Reserve at least a quarter for first references. A scan can turn
	// over probation without displacing frequently reused paths.
	for s.stats.Protected > s.stats.Budget-s.stats.Budget/4 {
		cold := s.protected.Remove(s.protected.Back()).(*item)
		cold.hot = false
		s.stats.Protected -= cold.weight
		s.entries[cold.key] = s.probation.PushFront(cold)
	}
	return it.value
}
func (s *shard) remove(el *list.Element) {
	it := el.Value.(*item)
	if it.hot {
		s.protected.Remove(el)
		s.stats.Protected -= it.weight
	} else {
		s.probation.Remove(el)
	}
	delete(s.entries, it.key)
	s.stats.Resident -= it.weight
}
func (s *shard) insert(k key, v any, weight int64) {
	overhead := int64(256 + len(k.id) + len(k.scope) + len(k.kind))
	if weight <= 0 || weight > s.stats.Budget-s.stats.Protected-overhead {
		s.stats.Bypassed++
		return
	}
	weight += overhead
	for s.stats.Resident > s.stats.Budget-weight {
		s.remove(s.probation.Back())
		s.stats.Evictions++
	}
	// Directory links may be substrings of a much larger decoded page.
	k.id = strings.Clone(k.id)
	s.entries[k] = s.probation.PushFront(&item{key: k, value: v, weight: weight})
	s.stats.Resident += weight
}

// Get coalesces concurrent faults. Load runs outside locks. A waiting
// request may cancel without canceling another reader's I/O.
func (h Handle) Get(ctx context.Context, kind, id string, load func() (any, int64, error)) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p := h.Pool
	if p == nil {
		v, _, err := load()
		return v, err
	}
	k := key{h.Scope, id, kind}
	s := p.partition(id)
	acquired := false
	for {
		s.mu.Lock()
		if el := s.entries[k]; el != nil {
			v := s.touch(el)
			s.mu.Unlock()
			if acquired {
				<-p.loads
			}
			return v, nil
		}
		if f := s.pending[k]; f != nil {
			s.stats.Joined++
			s.mu.Unlock()
			if acquired {
				<-p.loads
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-f.done:
				return f.value, f.err
			}
		}
		if acquired {
			break
		}
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case p.loads <- struct{}{}:
			acquired = true
		}
	}
	f := &flight{done: make(chan struct{})}
	s.pending[k] = f
	s.stats.Loads++
	s.mu.Unlock()
	value, weight, err := load()
	s.mu.Lock()
	f.value, f.err = value, err
	if s.pending[k] == f {
		delete(s.pending, k)
		if err == nil {
			s.insert(k, value, weight)
		}
	}
	close(f.done)
	s.mu.Unlock()
	<-p.loads
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return value, err
}

// Forget also fences late completion of a load that began before retirement.
func (h Handle) Forget(kind, id string) {
	if h.Pool == nil {
		return
	}
	k := key{h.Scope, id, kind}
	s := h.Pool.partition(id)
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.pending, k)
	if el := s.entries[k]; el != nil {
		s.remove(el)
		s.stats.Invalidated++
	}
}

func (p *Pool) Stats() Stats {
	var st Stats
	if p == nil {
		return st
	}
	for i := range p.shards {
		s := &p.shards[i]
		s.mu.Lock()
		a := s.stats
		st.Entries += uint64(len(s.entries))
		s.mu.Unlock()
		st.Budget += a.Budget
		st.Resident += a.Resident
		st.Protected += a.Protected
		st.Hits += a.Hits
		st.Loads += a.Loads
		st.Joined += a.Joined
		st.Evictions += a.Evictions
		st.Bypassed += a.Bypassed
		st.Invalidated += a.Invalidated
	}
	st.Prefetched = p.prefetched.Load()
	return st
}

// Lookup borrows a resident value without starting or waiting for I/O.
func (h Handle) Lookup(kind, id string) (any, bool) {
	if h.Pool == nil {
		return nil, false
	}
	s := h.Pool.partition(id)
	s.mu.Lock()
	defer s.mu.Unlock()
	el := s.entries[key{h.Scope, id, kind}]
	if el == nil {
		return nil, false
	}
	return s.touch(el), true
}
