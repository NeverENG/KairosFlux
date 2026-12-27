package attribution

import (
	"context"
	"testing"
	"testing/synctest"
)

func TestRecentPairBoundaries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		access, revoke := context.WithCancel(t.Context())
		w := newRecentPair(access)
		prev, next := new(Tracker), new(Tracker)
		key := publication{Contract: "first", Previous: "x", Checkpoint: "y"}
		a := transition{key, prev, &Delivery{Tracker: next}}
		w.remember(access, a)
		cached := w.snapshot()
		if cached.lookup("first", "x") != prev || cached.lookup("first", "y") != next || cached.lookup("second", "y") != nil || cached.lookup("first", "z") != nil {
			t.Fatal("crossed endpoint or contract boundary")
		}
		canceled, cancel := context.WithCancel(access)
		cancel()
		w.remember(canceled, transition{})
		if w.snapshot() != a {
			t.Fatal("cancelled completion evicted result")
		}
		bad := key
		bad.Previous = "unknown"
		if d, err := (Feed{}).resolve(access, bad, Bindings{}, nil, w); err == nil || d != nil || w.snapshot() != a {
			t.Fatal("missing predecessor returned or retained a partial transition")
		}
		revoke()
		synctest.Wait()
		if w.snapshot() != (transition{}) {
			t.Fatal("revoked reader retained evidence")
		}
		// A cancellation callback can race propagation to a worker's context.
		w.remember(t.Context(), a)
		if w.snapshot() != (transition{}) {
			t.Fatal("late worker republished a revoked view")
		}
	})
}
