package profile_test

import (
	"context"
	"fmt"
	"testing"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/profile"
)

func TestTrackedProfileAfterRestart(t *testing.T) {
	ctx := context.Background()
	opts := kf.Options{DataDir: t.TempDir()}
	db, err := kf.NewEmbedded(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { db.Close() }()
	g := profile.Group{Subject: "subject"}
	groups := map[string]profile.Group{"active": g, "empty": {Subject: "absent"}}
	decodes, calls := 0, 0
	def := profile.Definition{Revision: "1", Steps: []string{"A", "B"}, Decode: func(b []byte) (profile.Event, error) {
		decodes++
		return profile.Event{Group: g, At: int64(b[0]), Kind: string(b[1])}, nil
	}}
	var rules []dependency.Rule
	for _, sub := range [][2]string{{"active", "value"}, {"active", "witness"}, {"active", "proof"}, {"empty", "value"}, {"empty", "proof"}} {
		rules = append(rules, dependency.Rule{ID: sub[0] + "." + sub[1], Revision: "1", Eval: func(ctx context.Context, v *dependency.View) (dependency.Fields, error) {
			calls++
			b, ok := v.Projected(sub[0], sub[1])
			if !ok {
				return nil, fmt.Errorf("missing %v", sub)
			}
			return dependency.Fields{"data": b}, nil
		}})
	}
	put := func(k, b string) evidence.Ref {
		n, err := db.PutVersioned(k, []byte(b), 1, "test", 1)
		if err != nil {
			t.Fatal(err)
		}
		return evidence.Pin(k, n, []byte(b))
	}
	cut := evidence.Cut{Name: "s", Position: "1", Complete: true, Refs: []evidence.Ref{put("a", "1A"), put("b", "2B")}}
	s, err := evidence.Capture(ctx, db, evidence.Scope{Name: "scope", Until: 100}, evidence.Source{Cut: cut, Reader: db})
	if err != nil {
		t.Fatal(err)
	}
	index, err := profile.Build(s, def, 1)
	if err != nil {
		t.Fatal(err)
	}
	tracker, err := index.Track(ctx, groups, rules...)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := tracker.Save(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = kf.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	tracker, err = profile.RestoreTracker(ctx, db, receipt, def, groups, rules...)
	if err != nil || calls != 5 || decodes != 2 {
		t.Fatal(err, calls, decodes)
	}
	advance := func(want ...string) profile.Propagation {
		cut.Position += "."
		s, err = s.Advance(ctx, db, evidence.Source{Cut: cut, Reader: db})
		if err != nil {
			t.Fatal(err)
		}
		next, r, err := tracker.Refresh(ctx, s)
		if err != nil {
			t.Fatal(err)
		}
		if len(r.Dependencies.Steps) != len(want) {
			t.Fatalf("got %+v want %v", r.Dependencies, want)
		}
		for i, step := range r.Dependencies.Steps {
			if step.Rule != want[i] {
				t.Fatal(r.Dependencies)
			}
		}
		t.Logf("decoded=%d reused rows=%d recomputed=%v reused rules=%d", r.Profile.Decoded, r.Profile.Groups[g].ReusedRows, want, r.Dependencies.Reused)
		tracker = next
		return r
	}
	cut.Refs[1] = put("b", "2B")
	r := advance("active.witness", "active.proof")
	if r.Profile.Decoded != 0 || r.Profile.Groups[g].ReusedRows != 2 || !r.Profile.Groups[g].ProofInvalidated {
		t.Fatal(r)
	}
	cut.Refs[1] = put("b", "2X")
	advance("active.value", "active.witness", "active.proof")
	cut.Refs = append(cut.Refs, put("x", "3X"))
	advance("active.proof")
	cut.Complete = false
	advance("active.value", "active.proof", "empty.value", "empty.proof")
	advance()
	if b, _ := tracker.Graph().Get("active.value", "data"); string(b) != "unknown" {
		t.Fatal(string(b))
	}
}
