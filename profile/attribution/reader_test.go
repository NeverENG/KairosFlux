package attribution

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
)

type readResult struct {
	d   *Delivery
	err error
}

func startRead(g *readGroup, ctx context.Context, p publication) <-chan readResult {
	out := make(chan readResult, 1)
	go func() {
		d, err := g.read(ctx, p)
		out <- readResult{d, err}
	}()
	return out
}

func TestSharedReadCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		access, revoke := context.WithCancel(t.Context())
		defer revoke()
		g := Feed{}.Bind(access, Bindings{}).group
		release := make(chan struct{})
		calls := 0
		g.load = func(ctx context.Context, p publication) (*Delivery, error) {
			calls++
			<-release
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return &Delivery{Tracker: &Tracker{}, Changed: []string{"a"}, Withdrawn: map[string]string{"a": "p"}}, nil
		}
		p := publication{Checkpoint: "x"}
		first, cancel := context.WithCancel(t.Context())
		leader := startRead(g, first, p)
		synctest.Wait()
		a := startRead(g, t.Context(), p)
		b := startRead(g, t.Context(), p)
		synctest.Wait()
		cancel()
		if got := <-leader; got.err != context.Canceled || got.d != nil {
			t.Fatal(got)
		}
		synctest.Wait()
		if calls != 1 || g.pending[p].waiters != 2 {
			t.Fatal("duplicate or cancelled worker")
		}
		close(release)
		x, y := <-a, <-b
		if x.err != nil || y.err != nil {
			t.Fatal(x.err, y.err)
		}
		x.d.Changed[0] = "changed"
		delete(x.d.Withdrawn, "a")
		if y.d.Changed[0] != "a" || y.d.Withdrawn["a"] != "p" {
			t.Fatal("shared mutable result")
		}
		if _, err := g.read(t.Context(), p); err != nil || calls != 2 {
			t.Fatal("retained completed work", err, calls)
		}
		revoke()
		if d, err := g.read(t.Context(), p); d != nil || err != context.Canceled || calls != 2 {
			t.Fatal(d, err, calls)
		}
	})
}

func TestSharedReadReplacement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		access, revoke := context.WithCancel(t.Context())
		defer revoke()
		g := Feed{}.Bind(access, Bindings{}).group
		entered := make(chan context.Context, 2)
		released := make(chan chan struct{}, 2)
		g.load = func(ctx context.Context, p publication) (*Delivery, error) {
			gate := make(chan struct{})
			released <- gate
			entered <- ctx
			<-gate // Simulate an archive read with no cancellation API.
			return nil, errors.New("stale")
		}
		p := publication{Checkpoint: "x"}
		ctx, stop := context.WithCancel(t.Context())
		old := startRead(g, ctx, p)
		worker := <-entered
		stop()
		if got := <-old; got.err != context.Canceled || worker.Err() != context.Canceled {
			t.Fatal(got.err, worker.Err())
		}
		next := startRead(g, t.Context(), p)
		current := <-entered
		close(<-released)
		synctest.Wait()
		if len(g.pending) != 1 {
			t.Fatal("late completion evicted new attempt")
		}
		revoke()
		if got := <-next; got.err != context.Canceled || current.Err() != context.Canceled {
			t.Fatal(got.err, current.Err())
		}
		close(<-released)
		synctest.Wait()
		if len(g.pending) != 0 {
			t.Fatal("leaked work")
		}
	})
}

func TestSharedReadIsolation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := Feed{}.Bind(t.Context(), Bindings{}).group
		failed := errors.New("archive unavailable")
		release := make(chan struct{})
		g.load = func(ctx context.Context, p publication) (*Delivery, error) {
			<-release
			return nil, failed
		}
		var results []<-chan readResult
		for _, p := range []publication{{Previous: "a", Checkpoint: "x"}, {Previous: "b", Checkpoint: "x"}, {Previous: "a", Checkpoint: "x", Contract: "other"}} {
			results = append(results, startRead(g, t.Context(), p), startRead(g, t.Context(), p))
		}
		synctest.Wait()
		if len(g.pending) != 3 {
			t.Fatal("different transitions coalesced")
		}
		close(release)
		for _, result := range results {
			if got := <-result; got.err != failed || got.d != nil {
				t.Fatal(got)
			}
		}
		synctest.Wait()
		if len(g.pending) != 0 {
			t.Fatal("failure retained")
		}
	})
}

func TestSharedReadCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		access, revoke := context.WithCancel(t.Context())
		defer revoke()
		g := Feed{}.Bind(access, Bindings{}).group
		release := make(chan struct{})
		entered := make(chan struct{}, 2*maxActiveRestores)
		g.load = func(ctx context.Context, p publication) (*Delivery, error) {
			entered <- struct{}{}
			<-release
			return nil, ctx.Err()
		}
		// The archive is stalled. Every caller cancels and immediately retries.
		for range 2 * maxActiveRestores {
			ctx, cancel := context.WithCancel(t.Context())
			out := startRead(g, ctx, publication{})
			synctest.Wait()
			cancel()
			if got := <-out; got.err != context.Canceled || got.d != nil {
				t.Fatal(got)
			}
		}
		synctest.Wait()
		if len(entered) != maxActiveRestores || len(g.pending) != 0 {
			t.Fatal(len(entered), len(g.pending))
		}
		revoke()
		close(release)
		synctest.Wait()
		if len(entered) != maxActiveRestores || len(g.slots) != 0 {
			t.Fatal("queued work escaped cancellation")
		}
	})
}
