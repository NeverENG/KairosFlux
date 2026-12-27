package semantic_test

import (
	"context"
	"fmt"
	"testing"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

var member = semantic.Family{Source: "members", Template: "m:*"}
var account = semantic.Family{Source: "accounts", Template: "acct/*"}

func bridge(t *testing.T, domain, variant string, limit int) (semantic.Study, evidence.Archive) {
	t.Helper()
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	source := func(name string) evidence.Source {
		return evidence.Source{Cut: evidence.Cut{Name: name, Position: "v1", Complete: true}, Reader: db}
	}
	a, b, c := source(member.Source), source(account.Source), source(domain)
	put := func(src *evidence.Source, k, v string) {
		n, err := db.PutVersioned(k, []byte(v), 1, src.Name, 1)
		if err != nil {
			t.Fatal(err)
		}
		src.Refs = append(src.Refs, evidence.Pin(k, n, []byte(v)))
	}
	for i := range 48 {
		v := "{}"
		if variant == "stale" && i == 3 {
			v = `{"changed":true}`
		}
		put(&a, fmt.Sprintf("m:M%d", i), v)
		put(&b, fmt.Sprintf("acct/X%d", 900-i), "{}")
		j, k := i, i
		switch variant {
		case "forward":
			if i == 1 {
				j = 0
			}
		case "reverse":
			if i == 1 {
				k = 0
			}
		case "swap":
			if i < 2 {
				k = 1 - i
			}
		case "repeat":
			if i == 1 {
				j, k = 0, 0
			}
		}
		put(&c, fmt.Sprintf("row:%d", i), fmt.Sprintf(`{"f":"M%d","g":"X%d"}`, j, 900-k))
	}
	ctx := context.Background()
	snap, err := evidence.Capture(ctx, db, evidence.Scope{Name: "test", Until: 10}, a, b, c)
	if err != nil {
		t.Fatal(err)
	}
	study, err := semantic.KV().Investigate(ctx, db, snap, domain, 5, belief.Policy{MinDiscovery: 5, MinValidation: 3}, limit)
	if err != nil {
		t.Fatal(err)
	}
	return study, db
}

func TestConcept(t *testing.T) {
	for _, variant := range []string{"repeat", "forward", "reverse"} {
		s, _ := bridge(t, "orders", variant, 2)
		paths, err := s.Concepts(context.Background(), member, account)
		if err != nil || len(paths) != 1 {
			t.Fatal(err, paths)
		}
		p := paths[0]
		if p.Rows != 48 || p.NovelPairs == 0 || p.Left.From.Path != "value/f" || p.Right.From.Path != "value/g" {
			t.Fatal(p)
		}
		if variant == "repeat" {
			if p.Pairs != 47 || p.Collision != nil {
				t.Fatal(p)
			}
		} else if p.Collision == nil || p.Collision.First.Bridge == p.Collision.Second.Bridge {
			t.Fatal(p)
		}
	}
	partial, _ := bridge(t, "orders", "", 1)
	if _, err := partial.Concepts(context.Background(), member, account); err == nil {
		t.Fatal("unverified path")
	}
}
