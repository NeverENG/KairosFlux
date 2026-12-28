package semantic

import (
	"testing"

	"github.com/ChronoBrew/KairosFlux/evidence"
)

func TestCollisionScope(t *testing.T) {
	// Two distinct collisions in one source. The first global counterexample
	// alone cannot explain the other subject's conflict.
	ref := func(key string) evidence.Ref { return evidence.Ref{Key: key} }
	path := &alignment{byLeft: map[evidence.Ref]Binding{}, byRight: map[evidence.Ref]Binding{}}
	independent := &alignment{byLeft: map[evidence.Ref]Binding{}}
	for _, id := range []string{"a", "b", "c"} {
		row := Binding{Left: ref("member/" + id), Right: ref("account/" + id), Bridge: evidence.Ref{PayloadHash: "one"}}
		path.byLeft[row.Left] = row
		path.byRight[row.Right] = row
		row.Bridge.PayloadHash = "two"
		independent.byLeft[row.Left] = row
	}
	a := path.byLeft[ref("member/a")]
	b := path.byLeft[ref("member/b")]
	path.collide(a.Left, a, Binding{Left: a.Left, Right: ref("account/other")})
	path.collide(b.Right, b, Binding{Left: ref("member/other"), Right: b.Right})
	rows := []observation{{path: path}, {path: independent}}
	check := func(id string, want IdentityState) Identity {
		t.Helper()
		got := reconcile(Predicate{Role: "payer"}, ref("member/"+id), rows)
		if got.State != want {
			t.Fatal(id, got.State, want)
		}
		return got
	}
	check("c", Conflicting)
	rows[0].perBinding = true
	check("c", Corroborated)
	check("a", Conflicting)
	conflict := check("b", Conflicting).Evidence[0].Concept.Collision
	if conflict == nil || conflict.First != b {
		t.Fatal(conflict)
	}
	conflict.First = Binding{}
	if check("b", Conflicting).Evidence[0].Concept.Collision.First != b {
		t.Fatal("mutable witness")
	}
}
