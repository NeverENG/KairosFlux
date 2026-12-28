package evolution_test

import (
	"context"
	"errors"
	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/evolution"
	"testing"
	"time"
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
