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

func dataset(t testing.TB, domain, variant string) (*evidence.Snapshot, evidence.Archive) {
	t.Helper()
	db, err := kf.NewEmbedded(kf.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return datasetIn(t, db, domain, variant), db
}

func datasetIn(t testing.TB, db *kf.Engine, domain, variant string) *evidence.Snapshot {
	t.Helper()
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
		if domain == "" {
			continue
		}
		switch domain {
		case "registry":
			put(&c, fmt.Sprintf("entry/%d", i+100), fmt.Sprintf(`{"principal":"M%d","ref":{"code":"X%d"}}`, j, 900-k))
		case "billing":
			put(&c, fmt.Sprintf("bill#%d", 800-i), fmt.Sprintf(`{"debit":"X%d","party":"M%d"}`, 900-k, j))
		default:
			put(&c, fmt.Sprintf("row:%d", i), fmt.Sprintf(`{"f":"M%d","g":"X%d"}`, j, 900-k))
		}
	}
	ctx := context.Background()
	sources := []evidence.Source{a, b}
	if domain != "" {
		sources = append(sources, c)
	}
	snap, err := evidence.Capture(ctx, db, evidence.Scope{Name: "test", Until: 10}, sources...)
	if err != nil {
		t.Fatal(err)
	}
	return snap
}

func bridge(t testing.TB, domain, variant string, limit int) (semantic.Study, evidence.Archive) {
	t.Helper()
	snap, db := dataset(t, domain, variant)
	return studyIn(t, db, snap, domain, limit), db
}

func studyIn(t testing.TB, db evidence.Archive, snap *evidence.Snapshot, domain string, limit int) semantic.Study {
	t.Helper()
	study, err := semantic.KV().Investigate(context.Background(), db, snap, domain, 5, belief.Policy{MinDiscovery: 5, MinValidation: 3}, limit)
	if err != nil {
		t.Fatal(err)
	}
	return study
}

func TestConcept(t *testing.T) {
	for _, variant := range []string{"repeat", "forward", "reverse"} {
		s, _ := bridge(t, "orders", variant, 2)
		paths, err := s.Concepts(context.Background(), member, account)
		if err != nil || len(paths) != 1 {
			t.Fatal(err, paths)
		}
		p := paths[0]
		want := map[string]string{"repeat": "one-to-one", "forward": "one-to-many", "reverse": "many-to-one"}
		if p.Cardinality() != want[variant] {
			t.Fatal(p.Cardinality())
		}
		comparisons, err := s.DiscoverConcepts(context.Background())
		if err != nil || len(comparisons) != 1 || comparisons[0].Left != account || comparisons[0].Right != member || len(comparisons[0].Concepts) != 1 {
			t.Fatal(comparisons, err)
		}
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
	pending, err := partial.DiscoverConcepts(context.Background())
	if err != nil || len(pending) != 1 || pending[0].Blocked == nil {
		t.Fatal(pending, err)
	}
	if _, err := partial.Concepts(context.Background(), member, account); err == nil {
		t.Fatal("unverified path")
	}
}

func TestIdentity(t *testing.T) {
	ctx := context.Background()
	s, _ := bridge(t, "orders", "", 2)
	check := func(state semantic.IdentityState, want error, peers ...semantic.Peer) semantic.Identity {
		t.Helper()
		got, err := s.Identify(ctx, member, account, "m:M0", peers...)
		if got.State != state || err != want {
			t.Fatal(got, err)
		}
		return got
	}
	check(semantic.Pending, nil)
	peer := semantic.Peer{Left: member, Right: account, Domain: "registry", Position: "v1", Role: "owner", Ask: func(context.Context, semantic.Inquiry) (semantic.Study, error) {
		t.Fatal("unexpected call")
		return semantic.Study{}, nil
	}}
	check(semantic.Pending, semantic.ErrRedundant, peer, peer)
	other := peer
	other.Right = member
	check(semantic.Pending, nil, other)
	ask := func(variant string) semantic.Peer {
		study, _ := bridge(t, peer.Domain, variant, 2)
		p := peer
		p.Ask = func(context.Context, semantic.Inquiry) (semantic.Study, error) { return study, nil }
		return p
	}
	check(semantic.Pending, semantic.ErrCutMismatch, ask("stale"))
	got := check(semantic.Conflicting, nil, ask("swap"))
	if len(got.Evidence) != 2 || got.Evidence[1].Binding.Right.Key != "acct/X899" {
		t.Fatal(got)
	}
}
