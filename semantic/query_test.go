package semantic

import (
	"context"
	"errors"
	"strconv"
	"testing"

	"github.com/ChronoBrew/KairosFlux/internal/pagepool"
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

func TestBatchReturnsToReuse(t *testing.T) {
	a := &pooledArchive{pageArchive{}, pagepool.Handle{Pool: pagepool.New(1 << 20)}}
	const n = 512
	c := column{counts: make(map[string]int, n), field: Field{Usable: n, Kinds: map[string]int{"string": n}}}
	for i := range n {
		c.counts[strconv.Itoa(i)] = 1
	}
	col, err := c.persist(t.Context(), a)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := col.open(t.Context(), a, "value", n)
	if err != nil {
		t.Fatal(err)
	}
	q := newProbe(a)
	q.family = new(queryFamily)
	read := func(offset int) {
		var terms [blockWidth]string
		for i := range terms {
			terms[i] = strconv.Itoa(offset + i)
		}
		got, err := q.counts(t.Context(), opened, terms[:])
		if err != nil {
			t.Fatal(err)
		}
		for _, v := range got {
			if v != 1 {
				t.Fatal(got)
			}
		}
	}
	for i := range 24 {
		read(i * blockWidth)
	}
	if q.family.misses.Load() < 8 {
		t.Fatal("random batches stayed on the reuse path")
	}
	for range 18 {
		read(300)
	}
	if q.family.misses.Load() != 0 {
		t.Fatal("reuse did not recover")
	}
	before := a.h.Pool.Stats()
	read(300)
	if a.h.Pool.Stats() != before {
		t.Fatal("a hot batch still consulted the page pool")
	}
}
