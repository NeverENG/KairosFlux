package workplace

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"sync"

	"github.com/ChronoBrew/KairosFlux/internal/maintenance"
	"github.com/ChronoBrew/KairosFlux/internal/pagepool"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

// The engine owns one memo per workplace. It contains addresses and counts,
// never readers, model callbacks, payloads or a second source of truth.
type reachability struct {
	image                           maintenance.Image
	graph                           *maintenance.Reachability
	heads                           map[string]uint64
	pins                            map[string]bool
	policy                          Retention
	retained, branches, unavailable int

	// Concurrent publishers hold a shared gate. Record only new objects and
	// the highest successful CAS per head. A missing interval is read from WAL/LSM.
	mu       sync.Mutex
	added    map[string]int
	advanced map[string]uint64
	invalid  bool
}

func newReachability(p Retention) *reachability {
	p.Snapshots = slices.Clone(p.Snapshots)
	return &reachability{
		graph:    maintenance.NewReachability(),
		heads:    map[string]uint64{},
		pins:     map[string]bool{},
		policy:   p,
		added:    map[string]int{},
		advanced: map[string]uint64{},
	}
}
func (m *reachability) matches(p Retention) bool {
	return m != nil && !m.invalid && m.policy.KeepLast == p.KeepLast && slices.Equal(m.policy.Snapshots, p.Snapshots)
}

type objectStore struct {
	mu     sync.Mutex
	staged map[string]int
	*namespace
	port *maintenance.Port
}

func (o *objectStore) PutVersionedIf(k string, n uint64, data []byte, ts int64, source string, schema uint32) (uint64, bool, error) {
	seq, ok, err := o.namespace.PutVersionedIf(k, n, data, ts, source, schema)
	if ok && o.staged != nil {
		o.mu.Lock()
		o.staged[k] = len(data)
		o.mu.Unlock()
	}
	if ok || err != nil {
		o.port.Record(managedPrefix+k, seq, len(data), err)
	}
	return seq, ok, err
}

// Called under Gate.RLock through publication. A branch basis or an
// ambiguous write invalidates the proof and forces a checked rebuild.
func (m *reachability) Record(key string, seq uint64, size int, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.invalid {
		return
	}
	switch {
	case err != nil || seq == 0:
		m.invalid = true
	case strings.HasPrefix(key, managedPrefix) && seq == 1:
		m.added[strings.TrimPrefix(key, managedPrefix)] = size
	case strings.HasPrefix(key, headPrefix):
		m.advanced[key] = max(m.advanced[key], seq)
	default:
		m.invalid = true
	}
}

type traversal struct {
	ctx     context.Context
	w       *Workplace
	objects Store
	*reachability
	roots  map[string]bool
	report *CompactionReport
}

func (t *traversal) apply(h catalogHead, delta int) error {
	if !h.Managed {
		return nil
	}
	key := semantic.SurveyBlockKey(h.Survey)
	if delta < 0 {
		t.roots[key] = true
	}
	err := semantic.WalkSurvey(t.ctx, t.objects, h.Survey, h.Snapshot, func(key string) (bool, error) {
		t.report.Edges++
		return t.graph.Edge(key, delta)
	})
	if err != nil {
		return err
	}
	if _, err := t.graph.Edge(viewPrefix+h.View, delta); err != nil {
		return err
	}
	t.retained += delta
	return nil
}
func readHead(data []byte) (catalogHead, error) {
	var h catalogHead
	if json.Unmarshal(data, &h) != nil || !digest(h.Snapshot) || !digest(h.Survey) || !digest(h.View) {
		return h, ErrCorrupt
	}
	return h, nil
}
func (t *traversal) version(key string, n uint64) (catalogHead, error) {
	if err := t.ctx.Err(); err != nil {
		return catalogHead{}, err
	}
	v, ok, err := t.w.archive.GetVersion(key, n)
	if err != nil {
		return catalogHead{}, err
	}
	if !ok || v.PersistedHash != v.PayloadHash() {
		return catalogHead{}, ErrCorrupt
	}
	return readHead(v.Payload)
}

// Link before unlink. Shared subtrees never drop to zero during a handoff,
// so replacing a single leaf visits only the two changed spines.
func (t *traversal) advance() error {
	for k, size := range t.added {
		if err := t.graph.Add(k, size); err != nil {
			return err
		}
	}
	width := max(t.policy.KeepLast, 1)
	for k, tip := range t.advanced {
		for t.heads[k] < tip {
			n := t.heads[k] + 1
			h, err := t.version(k, n)
			if err != nil {
				return err
			}
			if err := t.apply(h, 1); err != nil {
				return err
			}
			if n > width {
				old, err := t.version(k, n-width)
				if err != nil {
					return err
				}
				if !t.pins[old.Snapshot] {
					if err := t.apply(old, -1); err != nil {
						return err
					}
				}
			}
			t.heads[k] = n
		}
	}
	clear(t.added)
	clear(t.advanced)
	return nil
}

func (o *objectStore) SemanticPages() pagepool.Handle { return o.port.Pages }
