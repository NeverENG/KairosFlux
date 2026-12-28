package pagepool

import (
	"context"
	"errors"
	"runtime"
	"strconv"
	"testing"
	"time"
)

func TestScanResistance(t *testing.T) {
	p := New(4096)
	a, b := Handle{p, "a"}, Handle{p, "b"}
	read := func(h Handle, id string, weight int64) {
		v, err := h.Get(t.Context(), "k", id, func() (any, int64, error) { return h.Scope, weight, nil })
		if err != nil || v != h.Scope {
			t.Fatal(v, err)
		}
	}
	read(a, "hot", 512)
	read(a, "hot", 512)
	read(b, "hot", 512)
	for i := range 100 {
		read(a, strconv.Itoa(i), 512)
	}
	read(a, "big", 4096)
	read(a, "hot", 512)
	s := p.Stats()
	if s.Resident > s.Budget || s.Protected == 0 || s.Bypassed != 1 || s.Hits != 2 || s.Evictions == 0 {
		t.Fatal(s)
	}
	a.Forget("k", "hot")
	if p.Stats().Protected != 0 {
		t.Fatal(p.Stats())
	}
}

func TestConcurrentRetirement(t *testing.T) {
	h := Handle{Pool: New(4096)}
	started, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		h.Get(t.Context(), "k", "id", func() (any, int64, error) { close(started); <-release; return "old", 1, nil })
	}()
	<-started
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	wait := make(chan error, 1)
	load := func() (any, int64, error) { return "new", 1, nil }
	go func() { _, err := h.Get(ctx, "k", "id", load); wait <- err }()
	for h.Pool.Stats().Joined == 0 && ctx.Err() == nil {
		runtime.Gosched()
	}
	cancel()
	if err := <-wait; err != context.Canceled {
		t.Error(err)
	}
	h.Forget("k", "id")
	v, err := h.Get(t.Context(), "k", "id", load)
	close(release)
	<-done
	if v != "new" || err != nil {
		t.Fatal(v, err)
	}
	v, err = h.Get(t.Context(), "k", "id", load)
	if v != "new" || err != nil || h.Pool.Stats().Loads != 2 {
		t.Fatal(v, err, h.Pool.Stats())
	}
}

func TestAdaptiveWindow(t *testing.T) {
	h := Handle{Pool: New(4096)}
	calls := make([]int, 32)
	err := h.Execute(t.Context(), 32, func(i int) (bool, error) { calls[i]++; return i < 5, nil })
	if err != nil || h.Pool.Stats().Prefetched != 6 {
		t.Fatal(err, h.Pool.Stats())
	}
	for _, n := range calls {
		if n != 1 {
			t.Fatal(calls)
		}
	}
	fail := errors.New("failure")
	err = h.Execute(t.Context(), 32, func(i int) (bool, error) {
		if i == 3 {
			return false, fail
		}
		return true, nil
	})
	if !errors.Is(err, fail) || len(h.Pool.ahead) != 0 {
		t.Fatal(err)
	}
}
