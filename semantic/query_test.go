package semantic

import (
	"context"
	"errors"
	"testing"
)

func TestLowReuseRecovery(t *testing.T) {
	f := new(queryFamily)
	for range 8 {
		if f.bypass() {
			t.Fatal("premature bypass")
		}
		if err := f.cold(t.Context(), [32]byte{}, nil, func() error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	skipped := 0
	for range 16 {
		if f.bypass() {
			skipped++
		}
	}
	if skipped != 14 {
		t.Fatal(skipped)
	}
}

func TestColdBatchIsolation(t *testing.T) {
	f := new(queryFamily)
	key := [32]byte{1}
	leader := &coldBatch{key: key, done: make(chan struct{})}
	f.active.Store(leader)
	out := make([]int, 1)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	fail := func() error { t.Fatal("unexpected load"); return nil }
	if err := f.cold(ctx, key, out, fail); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := f.cold(t.Context(), [32]byte{2}, out, func() error { out[0] = 7; return nil }); err != nil || out[0] != 7 {
		t.Fatal(err, out)
	}
	leader.result = []int{42}
	close(leader.done)
	if err := f.cold(t.Context(), key, out, fail); err != nil || out[0] != 42 {
		t.Fatal(err, out)
	}
	out[0] = 0
	if leader.result[0] != 42 {
		t.Fatal("borrowed result")
	}
}
