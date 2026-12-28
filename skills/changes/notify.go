package changes

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/profile/attribution"
)

const NotifySkillID = "kairosflux.attribution.available.v1"

// A notice carries no callback URL, raw evidence or subject identifier.
type notice struct {
	Subscription string `json:"subscription"`
	Sequence     uint64 `json:"sequence,string"`
	Checkpoint   string `json:"checkpoint"`
}

// NotifySkill binds one receiver to a trusted publisher. On a wakeup it
// pulls the journal in order, making each batch durable before acknowledging.
// A lost acknowledgement is repaired by Receive even if already stored.
func (i Inbox) NotifySkill(client *http.Client, publisher string, maxChanges int) (a2a.Skill, error) {
	if i.Store == nil || !validName(i.Subscription) || client == nil || publisher == "" || maxChanges <= 0 {
		return a2a.Skill{}, a2a.ErrInvalidInput
	}
	skill := a2a.Skill{ID: NotifySkillID, Name: "Profile publication available", Description: "Catch up an authorized profile inbox.", Tags: []string{"profile", "notification"}}
	skill.Run = func(ctx context.Context, raw json.RawMessage) (any, error) {
		var n notice
		if json.Unmarshal(raw, &n) != nil || n.Subscription != i.Subscription || n.Sequence == 0 || len(n.Checkpoint) != 64 {
			return nil, a2a.ErrInvalidInput
		}
		for {
			batch, err := i.Receive(ctx, client, publisher, maxChanges)
			if err != nil {
				return nil, err
			}
			if batch == nil {
				break
			}
			if batch.Sequence == n.Sequence && batch.Checkpoint != n.Checkpoint {
				return nil, attribution.ErrFeed
			}
			ok, err := batch.Ack(ctx)
			if err != nil {
				return nil, err
			}
			if !ok {
				return nil, attribution.ErrFeed
			}
			if batch.Sequence >= n.Sequence {
				break
			}
		}
		m, err := i.openBatch(ctx, n.Sequence)
		if err != nil {
			return nil, err
		}
		if m.Checkpoint != n.Checkpoint {
			return nil, attribution.ErrFeed
		}
		return n, nil
	}
	return a2a.Limit(skill, 1)
}

// Target is a preauthorized peer. Retry reports delivery failures from the
// peer's own worker. A slow subscriber cannot block publication or other peers.
type Target struct {
	Subscription string
	Client       *http.Client
	URL          string
	Retry        func(error)
}

func (t Target) push(ctx context.Context, seq uint64, id string) error {
	n := notice{t.Subscription, seq, id}
	for delay := 100 * time.Millisecond; ; delay = min(5*time.Second, 2*delay) {
		var accepted notice
		attempt, cancel := context.WithTimeout(ctx, 30*time.Second)
		err := a2a.Call(attempt, t.Client, t.URL, NotifySkillID, n, &accepted)
		cancel()
		if err == nil {
			if accepted == n {
				return nil
			}
			err = attribution.ErrFeed
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if t.Retry != nil {
			t.Retry(err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
}

// Run owns the publisher and one independent wakeup worker per peer.
// Cancel and wait for Run before closing its databases. Restart with the
// same bindings to recover both missed source writes and undelivered notices.
func Run(ctx context.Context, f attribution.Feed, plan attribution.Plan, targets ...Target) error {
	seen := map[string]bool{}
	for _, t := range targets {
		if !validName(t.Subscription) || t.URL == "" || t.Client == nil || seen[t.Subscription] {
			return a2a.ErrInvalidInput
		}
		seen[t.Subscription] = true
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	results := make(chan error, len(targets)+1)
	for _, target := range targets {
		wg.Go(func() { results <- f.ObserveHead(ctx, target.push) })
	}
	wg.Go(func() { results <- f.Evolve(ctx, plan) })
	err := <-results
	cancel()
	wg.Wait()
	return err
}
