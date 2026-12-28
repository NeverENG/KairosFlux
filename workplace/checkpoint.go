package workplace

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/ChronoBrew/KairosFlux/internal/maintenance"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

// One WAL-backed control record certifies an image and coalesces staged
// changes. Touched keys are hints: only the actual version pointers decide
// which generations to replay. An unfinished writer invalidates recovery.
const controlKey = "reach"

type checkpoint struct {
	Image                           maintenance.Image
	Heads                           map[string]uint64
	Pins                            map[string]bool
	Policy                          Retention
	Retained, Branches, Unavailable int
	Pending                         int
	Added                           map[string]int
	Touched                         map[string]bool
}

func readCheckpoint(p *maintenance.Port) (*checkpoint, error) {
	raw, err := p.Load(controlKey)
	if err != nil {
		return nil, err
	}
	if len(raw) <= 64 || string(raw[:64]) != temporal.HashPayload(raw[64:]) {
		return nil, nil
	}
	var c checkpoint
	if json.Unmarshal(raw[64:], &c) != nil || c.Heads == nil || c.Pins == nil || c.Pending < 0 {
		return nil, nil
	}
	return &c, nil
}
func invalidate(p *maintenance.Port) error { return p.Save(controlKey, []byte("rebuild")) }
func (c *checkpoint) write(p *maintenance.Port) error {
	data, err := json.Marshal(c)
	if err != nil {
		return err
	}
	if len(data) > 512<<10 {
		return invalidate(p)
	}
	return p.Save(controlKey, append([]byte(temporal.HashPayload(data)), data...))
}

// Start precedes all managed writes. Seal precedes the head CAS. Concurrent
// publishers serialize only the two short control updates, never staging.
func (o *objectStore) start() error {
	p := o.port
	p.Journal.Lock()
	defer p.Journal.Unlock()
	o.staged = nil
	c, err := readCheckpoint(p)
	if err != nil || c == nil {
		return err
	}
	c.Pending++
	if err := c.write(p); err != nil {
		return err
	}
	o.staged = map[string]int{}
	return nil
}
func (o *objectStore) seal(key string) error {
	if o.staged == nil {
		return nil
	}
	p := o.port
	p.Journal.Lock()
	defer p.Journal.Unlock()
	c, err := readCheckpoint(p)
	if err != nil || c == nil {
		return err
	}
	if c.Pending < 1 || len(o.staged) > 4096 {
		return invalidate(p)
	}
	if c.Added == nil {
		c.Added = map[string]int{}
	}
	if c.Touched == nil {
		c.Touched = map[string]bool{}
	}
	for k, n := range o.staged {
		c.Added[k] = n
	}
	c.Touched[key] = true
	c.Pending--
	return c.write(p)
}

func (w *Workplace) recoverReachability(ctx context.Context, p *maintenance.Port, policy Retention) (*reachability, error) {
	c, err := readCheckpoint(p)
	if err != nil || c == nil || c.Pending != 0 {
		return nil, err
	}
	m := newReachability(c.Policy)
	if !m.matches(policy) {
		return nil, nil
	}
	graph, err := maintenance.Restore(ctx, p, c.Image)
	if errors.Is(err, maintenance.ErrInventory) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	m.graph, m.image, m.heads, m.pins = graph, c.Image, c.Heads, c.Pins
	m.retained, m.branches, m.unavailable = c.Retained, c.Branches, c.Unavailable
	for k, size := range c.Added {
		if size < 0 || len(k) < 64 {
			return nil, nil
		}
		id := k[len(k)-64:]
		if !digest(id) || k != semantic.SurveyBlockKey(id) && k != viewPrefix+id {
			return nil, nil
		}
		m.added[k] = size
	}
	for key := range c.Touched {
		if !strings.HasPrefix(key, headPrefix) {
			return nil, nil
		}
		v, ok, err := w.archive.CurrentVersion(key)
		if err != nil {
			return nil, err
		}
		if !ok && m.heads[key] == 0 {
			continue
		}
		if !ok || v.Seq < m.heads[key] || v.PayloadHash() != v.PersistedHash {
			return nil, nil
		}
		if v.Seq > m.heads[key] {
			m.advanced[key] = v.Seq
		}
	}
	return m, nil
}

func (m *reachability) publishCheckpoint(p *maintenance.Port, b maintenance.Batch) error {
	c := checkpoint{Image: b.Image, Heads: m.heads, Pins: m.pins, Policy: m.policy, Retained: m.retained, Branches: m.branches, Unavailable: m.unavailable}
	if err := c.write(p); err != nil {
		return err
	}
	m.image = b.Image
	return nil
}
