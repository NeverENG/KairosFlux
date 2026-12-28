package semantic_test

import (
	"context"
	"errors"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

func liveSource(t testing.TB, name string) (*kf.Engine, semantic.Index) {
	t.Helper()
	idx, err := semantic.KV().Index(name)
	if err != nil {
		t.Fatal(err)
	}
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir(), Projection: idx.Projection()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db, idx
}

func TestObserveMembership(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	db, idx := liveSource(t, "orders")
	f := semantic.Filter{Template: "order:*", Equal: map[string]string{"value/state": "paid"}}
	s, err := idx.Subscribe(db, f, 1)
	if err != nil {
		t.Fatal(err)
	}
	f.Equal["value/state"] = "other"
	put := func(key, state string) {
		if _, err := db.PutVersioned(key, []byte(`{"state":"`+state+`"}`), 1, "test", 1); err != nil {
			t.Fatal(err)
		}
	}
	visits := 0
	empty := ""
	err = semantic.Observe(ctx, []semantic.Subscription{s}, func(ctx context.Context, views []evidence.Source) error {
		visits++
		v := views[0]
		if v.Complete || v.Name != "orders" {
			t.Fatal(v.Cut)
		}
		switch visits {
		case 1:
			if len(v.Refs) != 0 {
				t.Fatal(v.Cut)
			}
			empty = v.Position
			put("unrelated:9", "paid")
			put("order:3", "paid")
		case 2:
			if len(v.Refs) != 1 || v.Refs[0].Key != "order:3" || v.Refs[0].Seq != 1 {
				t.Fatal(v.Cut)
			}
			put("order:3", "void")
		case 3:
			if v.Position != empty || len(v.Refs) != 0 {
				t.Fatal(v.Cut)
			}
			put("order:4", "paid")
			put("order:5", "paid")
		default:
			t.Fatal("partial or duplicate selection")
		}
		return nil
	})
	if !errors.Is(err, semantic.ErrRowLimit) || visits != 3 {
		t.Fatal(visits, err)
	}
}

// Writes completed while the downstream callback was busy must be sampled
// together. Never emit a synthetic intermediate view with one stale side.
func TestPendingSourceBatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	a, ai := liveSource(t, "orders")
	b, bi := liveSource(t, "accounts")
	filter := semantic.Filter{Template: "row:*"}
	left, err := ai.Subscribe(a, filter, 4)
	if err != nil {
		t.Fatal(err)
	}
	right, err := bi.Subscribe(b, filter, 4)
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	err = semantic.Observe(ctx, []semantic.Subscription{left, right}, func(ctx context.Context, s []evidence.Source) error {
		calls++
		if len(s) != 2 || len(s[0].Refs) != calls-1 || len(s[1].Refs) != calls-1 {
			t.Fatalf("partial publication %d %+v", calls, s)
		}
		if calls == 2 {
			cancel()
			return nil
		}
		for _, db := range []*kf.Engine{a, b} {
			if _, err := db.PutVersioned("row:42", []byte("{}"), 1, "test", 1); err != nil {
				t.Fatal(err)
			}
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) || calls != 2 {
		t.Fatal(calls, err)
	}
}
