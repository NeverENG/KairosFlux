package changes

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/internal/immutable"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/profile/attribution"
)

// Inbox is the subscriber's durable copy, starting at publication one.
// Reserve one unique subscription per authorized source and consumer.
// Store must retain the full history and serialize conditional writes.
type Inbox struct {
	Store        attribution.Journal
	Subscription string
}

func (i Inbox) key() string {
	return "kf:attribution-inbox:v1:" + temporal.HashPayload([]byte(i.Subscription))
}

// Stored is a receipt for an already published local batch.
type Stored struct {
	Sequence   uint64
	Checkpoint string
	Total      int
	remote     *Delivery
}

// Ack advances the remote cursor only. A lost reply is safe to retry via Receive.
func (s *Stored) Ack(ctx context.Context) (bool, error) {
	if s == nil {
		return false, a2a.ErrInvalidInput
	}
	return s.remote.Ack(ctx)
}

type manifest struct {
	Checkpoint string
	Total      int
	Blocks     []string
}

const (
	inboxSource = "attribution-inbox"
	// Part of the v1 storage format, independent of transport boundaries.
	blockRows       = 256
	blockAliasBytes = 32 << 10
)

type staging struct {
	ctx   context.Context
	store attribution.Journal
	key   string
	manifest
	block []Change
	size  int
	group []immutable.Record
}

func (s *staging) flush() error {
	err := immutable.PutAll(s.ctx, s.store, inboxSource, s.group)
	clear(s.group)
	s.group = s.group[:0]
	return err
}

func (s *staging) seal() error {
	if len(s.block) == 0 {
		return nil
	}
	raw, err := json.Marshal(s.block)
	if err != nil {
		return err
	}
	hash := temporal.HashPayload(raw)
	s.group = append(s.group, immutable.Record{Key: s.key + ":" + hash, Hash: hash, Data: raw})
	s.Blocks = append(s.Blocks, hash)
	clear(s.block)
	s.block = s.block[:0]
	s.size = 0
	if len(s.group) == immutable.BatchSize {
		return s.flush()
	}
	return nil
}

func (s *staging) add(rows []Change, total int) error {
	s.Total = total
	for _, c := range rows {
		if len(s.block) == blockRows || s.size+len(c.Alias) > blockAliasBytes {
			if err := s.seal(); err != nil {
				return err
			}
		}
		s.block = append(s.block, c)
		s.size += len(c.Alias)
	}
	return nil
}

// Receive persists validated pages in bounded groups before publishing one
// manifest. No remote progress is made until Ack. Replaying the same sequence
// must produce byte-identical content, even if transport boundaries change.
func (i Inbox) Receive(ctx context.Context, client *http.Client, url string, maxChanges int) (*Stored, error) {
	if i.Store == nil {
		return nil, a2a.ErrInvalidInput
	}
	key := i.key()
	stage := staging{ctx: ctx, store: i.Store, key: key}
	d, err := receive(ctx, client, url, i.Subscription, maxChanges, stage.add)
	if err != nil || d == nil {
		return nil, err
	}
	if err := stage.seal(); err != nil {
		return nil, err
	}
	if err := stage.flush(); err != nil {
		return nil, err
	}
	m := stage.manifest
	m.Checkpoint = d.Checkpoint
	raw, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	seq, ok, err := i.Store.PutVersionedIf(key, d.Sequence-1, raw, time.Now().UnixNano(), inboxSource, 1)
	if err != nil {
		return nil, err
	}
	if !ok {
		// A crash can leave a physical version ahead of the committed head.
		// Its mere existence must never authorize acknowledgement.
		v, err := i.committed(ctx, d.Sequence)
		if err != nil {
			return nil, err
		}
		if v.PayloadHash() != temporal.HashPayload(raw) {
			return nil, attribution.ErrFeed
		}
	} else if seq != d.Sequence {
		return nil, attribution.ErrFeed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &Stored{d.Sequence, m.Checkpoint, m.Total, d}, nil
}

// Head reports the last locally published sequence, or zero for a new inbox.
// It is independent of the remote acknowledgement and business side effects.
func (i Inbox) Head(ctx context.Context) (uint64, error) {
	v, err := i.head(ctx)
	return v.Seq, err
}

func (i Inbox) head(ctx context.Context) (immutable.Version, error) {
	if i.Store == nil || !validName(i.Subscription) {
		return immutable.Version{}, a2a.ErrInvalidInput
	}
	var zero immutable.Version
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	key := i.key()
	v, ok, err := i.Store.CurrentVersion(key)
	if err != nil {
		return zero, err
	}
	if !ok {
		return zero, nil
	}
	if v.Seq == 0 || v.LogicalKey != key || v.PersistedHash != v.PayloadHash() {
		return zero, attribution.ErrFeed
	}
	return v, nil
}

func (i Inbox) committed(ctx context.Context, seq uint64) (immutable.Version, error) {
	v, err := i.head(ctx)
	if err != nil {
		return immutable.Version{}, err
	}
	if v.Seq < seq {
		return immutable.Version{}, attribution.ErrFeed
	}
	if v.Seq > seq {
		var zero immutable.Version
		key := i.key()
		var ok bool
		v, ok, err = i.Store.GetVersion(key, seq)
		if err != nil {
			return zero, err
		}
		if !ok || v.Seq != seq || v.LogicalKey != key || v.PersistedHash != v.PayloadHash() {
			return zero, attribution.ErrFeed
		}
	}
	return v, nil
}

// Replay visits a committed sequence in alias order and returns its checkpoint.
// Treat visits as provisional until success: a later read or callback can fail.
func (i Inbox) Replay(ctx context.Context, seq uint64, visit func(Change) error) (string, error) {
	if seq == 0 || visit == nil || i.Store == nil || !validName(i.Subscription) {
		return "", a2a.ErrInvalidInput
	}
	v, err := i.committed(ctx, seq)
	if err != nil {
		return "", err
	}
	var m manifest
	if json.Unmarshal(v.Payload, &m) != nil || len(m.Checkpoint) != 64 || m.Total < len(m.Blocks) {
		return "", attribution.ErrFeed
	}
	last := ""
	seen := 0
	key := i.key()
	for _, hash := range m.Blocks {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if len(hash) != 64 {
			return "", attribution.ErrFeed
		}
		raw, err := immutable.Read(i.Store, key+":"+hash, 1, hash)
		if err != nil {
			return "", err
		}
		var rows []Change
		if json.Unmarshal(raw, &rows) != nil || len(rows) == 0 || len(rows) > blockRows || len(rows) > m.Total-seen {
			return "", attribution.ErrFeed
		}
		for _, c := range rows {
			if !c.valid() || c.Alias <= last {
				return "", attribution.ErrFeed
			}
			if err := ctx.Err(); err != nil {
				return "", err
			}
			if err := visit(c); err != nil {
				return "", err
			}
			last = c.Alias
			seen++
		}
	}
	if seen != m.Total {
		return "", attribution.ErrFeed
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return m.Checkpoint, nil
}
