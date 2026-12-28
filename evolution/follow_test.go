package evolution_test

import (
	"context"
	"errors"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/evolution"
)

func TestOrderedCatchup(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s, err := evidence.Capture(ctx, db, evidence.Scope{Name: "test", Until: 10}, evidence.Source{Cut: evidence.Cut{Name: "orders", Position: "begin"}})
	if err != nil {
		t.Fatal(err)
	}
	in := []evolution.Input{{Source: "orders", Key: "txn", Store: db}}
	stop := errors.New("stop")
	var last *evidence.Snapshot
	var n int
	err = evolution.Follow(ctx, s, db, in, func(ctx context.Context, next *evidence.Snapshot) error {
		pin, _ := next.Sources()["orders"].Lookup("txn")
		if pin.Seq != uint64(n) {
			t.Fatal(pin, n)
		}
		switch n {
		case 0, 1:
			for range 16 {
				if _, err := db.PutVersioned("txn", []byte("same"), 1, "test", 1); err != nil {
					t.Fatal(err)
				}
			}
		case 9:
			return stop
		}
		last = next
		n++
		return nil
	})
	if !errors.Is(err, stop) {
		t.Fatal(err)
	}
	n = 8
	err = evolution.Follow(ctx, last, db, in, func(ctx context.Context, next *evidence.Snapshot) error {
		pin, _ := next.Sources()["orders"].Lookup("txn")
		if pin.Seq != uint64(n) {
			t.Fatal(pin, n)
		}
		if n == 32 {
			cancel()
		}
		n++
		return nil
	})
	if !errors.Is(err, context.Canceled) || n != 33 {
		t.Fatal(err, n)
	}
}

func TestOnlyPublishedHeadsWake(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var got []int
	err = evolution.Observe(ctx, []evolution.Key{{Store: db, Name: "a"}, {Store: db, Name: "b"}}, func(ctx context.Context, i int) error {
		got = append(got, i)
		if len(got) == 2 {
			if _, ok, err := db.PutVersionedIf("a", 1, nil, 1, "test", 1); err != nil || ok {
				t.Fatal(ok, err)
			}
			if _, err := db.PutVersioned("other", nil, 1, "test", 1); err != nil {
				t.Fatal(err)
			}
			if _, ok, err := db.PutVersionedIf("b", 0, nil, 1, "test", 1); err != nil || !ok {
				t.Fatal(ok, err)
			}
		}
		if len(got) == 3 {
			cancel()
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) || len(got) != 3 || got[2] != 1 {
		t.Fatal(err, got)
	}
}

func TestConcurrentSourcesWithSameKey(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	open := func() *kf.Engine {
		db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		return db
	}
	dst := open()
	const key = "event:1"
	var inputs []evolution.Input
	var sources []evidence.Source
	for _, name := range []string{"views", "orders"} {
		inputs = append(inputs, evolution.Input{Source: name, Key: key, Store: open()})
		sources = append(sources, evidence.Source{Cut: evidence.Cut{Name: name, Position: "empty"}})
	}
	first, err := evidence.Capture(ctx, dst, evidence.Scope{Name: "book", Until: 100}, sources...)
	if err != nil {
		t.Fatal(err)
	}
	const perSource = 32
	done := make(chan error, len(inputs))
	previous := first
	count := 0
	err = evolution.Follow(ctx, first, dst, inputs, func(ctx context.Context, next *evidence.Snapshot) error {
		if next == first {
			for _, in := range inputs {
				go func() {
					for n := 1; n <= perSource; n++ {
						if _, err := in.Store.(*kf.Engine).PutVersioned(key, []byte(in.Source), int64(n), "test", 1); err != nil {
							done <- err
							return
						}
					}
					done <- nil
				}()
			}
			return nil
		}
		delta, err := previous.Diff(next)
		if err != nil || len(delta.Changes) != 1 {
			t.Fatal(delta, err)
		}
		c := delta.Changes[0]
		data, err := next.Resolve(c.After)
		if err != nil || string(data) != c.After.Source || c.After.Seq != c.Before.Seq+1 || c.After.Key != key {
			t.Fatal(c, err)
		}
		previous = next
		count++
		if count == perSource*len(inputs) {
			cancel()
		}
		return nil
	})
	for range inputs {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if !errors.Is(err, context.Canceled) || count != perSource*len(inputs) {
		t.Fatal(count, err)
	}
}
