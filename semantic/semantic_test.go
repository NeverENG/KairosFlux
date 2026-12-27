package semantic

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/belief"
	"github.com/ChronoBrew/KairosFlux/branch"
	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

func TestFamiliesAndTypes(t *testing.T) {
	m := KV()
	family, fields, err := m.Decode("a", "k:423:001", []byte(`{"a/b":{"~id":9007199254740993},"b":true,"n":null,"items":[1,2]}`))
	if err != nil || family != "k:*:*" || fields["key/2"].Token != "001" || fields["value/a~1b/~0id"].Token != "9007199254740993" || fields["value/b"].Token != "" || fields["value/items"].Kind != "array" || fields["value/n"].Kind != "null" {
		t.Fatal(family, fields, err)
	}
	if _, _, err := m.Decode("a", "x", []byte(`{"a":1,"a":2}`)); err == nil {
		t.Fatal("duplicate field")
	}
}

func TestUnalignedSemanticDiscovery(t *testing.T) {
	ctx := context.Background()
	open := func(dir string) *kf.Engine {
		db, err := kf.NewEmbedded(kf.Options{DataDir: dir})
		if err != nil {
			t.Fatal(err)
		}
		return db
	}
	dir := t.TempDir()
	archive := open(dir)
	defer func() { archive.Close() }()
	left, right := open(t.TempDir()), open(t.TempDir())
	a := evidence.Cut{Name: "a", Position: "1", Complete: true}
	b := evidence.Cut{Name: "b", Position: "1", Complete: true}
	put := func(db *kf.Engine, c *evidence.Cut, k, v string) {
		n, err := db.PutVersioned(k, []byte(v), 1, c.Name, 1)
		if err != nil {
			t.Fatal(err)
		}
		pin := evidence.Pin(k, n, []byte(v))
		for i, old := range c.Refs {
			if old.Key == k {
				c.Refs[i] = pin
				return
			}
		}
		c.Refs = append(c.Refs, pin)
	}
	var special, id string
	for i := range 48 {
		key := fmt.Sprintf("event:%d", i)
		token := fmt.Sprint(int64(9007199254740993) + int64(i))
		if special == "" && belief.ValidationKey(key) {
			special = key
			id = token
		}
		put(left, &a, key, fmt.Sprintf(`{"t":{"f":%s},"flag":true}`, token))
		put(right, &b, "profile/"+token, fmt.Sprintf(`{"alias":"%s"}`, token))
	}
	put(right, &b, "other:1", `{}`)
	snap := func() *evidence.Snapshot {
		s, err := evidence.Capture(ctx, archive, evidence.Scope{Name: "mixed", Until: 10}, evidence.Source{Cut: a, Reader: left}, evidence.Source{Cut: b, Reader: right})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	s := snap()
	from := Endpoint{Family{"a", "event:*"}, "value/t/f"}
	m := KV()
	original := m.Decode
	m.Decode = func(source, key string, payload []byte) (string, map[string]Scalar, error) {
		if source == "a" && belief.ValidationKey(key) {
			t.Fatal("discovery leaked holdout")
		}
		return original(source, key, payload)
	}
	catalog, err := m.Discover(ctx, s, "a", 6)
	if err != nil || len(catalog.Entities) != 3 || len(catalog.Candidates) != 2 {
		t.Fatal(err, catalog)
	}
	t.Logf("candidates %+v", catalog.Candidates)
	m = KV()
	policy := belief.Policy{MinDiscovery: 6, MinValidation: 3}
	study, err := m.Investigate(ctx, archive, s, "a", 6, policy, 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := study.Resolve(from, special); !errors.Is(err, ErrAmbiguous) {
		t.Fatal(err)
	}
	limited, err := m.Investigate(ctx, archive, s, "a", 6, policy, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := limited.Resolve(from, special); !errors.Is(err, ErrAmbiguous) {
		t.Fatal("budget selected winner", err)
	}
	// Equal coverage cannot identify a column. A permutation can preserve
	// every match count while routing two cases to the wrong entity.
	if _, found, err := study.Distinguish(ctx, from); err != nil || found {
		t.Fatal(found, err)
	}
	old := slices.Clone(b.Refs)
	x, y := b.Refs[2].Key, b.Refs[3].Key
	put(right, &b, x, fmt.Sprintf(`{"alias":"%s"}`, strings.TrimPrefix(y, "profile/")))
	put(right, &b, y, fmt.Sprintf(`{"alias":"%s"}`, strings.TrimPrefix(x, "profile/")))
	permuted, _, err := study.Advance(ctx, snap())
	if err != nil {
		t.Fatal(err)
	}
	diff, found, err := permuted.Distinguish(ctx, from)
	if err != nil || !found || len(diff.Predictions) != 2 || diff.Predictions[0].Target.Key == diff.Predictions[1].Target.Key {
		t.Fatal(diff, err)
	}
	t.Logf("distinguishing case %s -> %s versus %s", diff.Subject.Key, diff.Predictions[0].Target.Key, diff.Predictions[1].Target.Key)
	b.Refs = old
	// The two plausible joins diverge on exactly one held-out record.
	key := "profile/" + id
	put(right, &b, key, `{"alias":"different"}`)
	revised := snap()
	next, impact, err := study.Advance(ctx, revised)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("impacts %+v", impact)
	relation, w, err := next.Resolve(from, special)
	if err != nil || relation.To.Path != "key/1" || len(w.Pins) != 2 || w.Pins[0].Key != special || w.Pins[1].Key != key || w.Pins[1].Seq != 2 {
		t.Fatal(err, relation, w)
	}
	if !slices.Equal(impact[0].Rebound, []string{special}) || !slices.Equal(impact[1].Checked, []string{special}) {
		t.Fatal(impact)
	}
	if _, _, err := study.Resolve(from, special); !errors.Is(err, ErrAmbiguous) {
		t.Fatal("old ambiguity lost")
	}
	if ws := next.Findings()[1].Belief.Counterexamples(1); len(ws) != 1 || ws[0].Match.Count != 0 || !ws[0].Match.Exhaustive {
		t.Fatal(ws)
	}
	main, err := branch.Create(ctx, archive, "main", "owner", dependency.Input{Snapshot: revised})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := next.Findings()[0].Belief.Stage(ctx, main, "discover", "reference")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := plan.Apply(ctx); err != nil {
		t.Fatal(err)
	}
	b.Complete = false
	incomplete, _, err := next.Advance(ctx, snap())
	if err != nil || incomplete.Findings()[0].Belief.Verification().State != belief.Inconclusive {
		t.Fatal(err)
	}
	// Even under partial coverage, two exact witnesses disprove uniqueness.
	put(right, &b, "profile/dup", fmt.Sprintf(`{"alias":"%s"}`, strings.TrimPrefix(b.Refs[1].Key, "profile/")))
	duplicate, _, err := incomplete.Advance(ctx, snap())
	if err != nil {
		t.Fatal(err)
	}
	examples := duplicate.Findings()[1].Belief.Counterexamples(1)
	if len(examples) != 1 || examples[0].Match.Count != 2 || len(examples[0].Pins) != 3 {
		t.Fatal(examples)
	}
	// Keep only two target tokens, repeated in both holdout partitions.
	b.Complete = true
	b.Refs = b.Refs[:2]
	for i, pin := range a.Refs {
		token := strings.TrimPrefix(b.Refs[i%2].Key, "profile/")
		put(left, &a, pin.Key, fmt.Sprintf(`{"t":{"f":"%s"}}`, token))
	}
	repeated, err := m.Investigate(ctx, archive, snap(), "a", 2, policy, 10)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := repeated.Resolve(from, special); !errors.Is(err, ErrRepeated) {
		t.Fatal(err, repeated.Discovery().Candidates)
	}
	resolvedID, err := next.Save(ctx)
	if err != nil {
		t.Fatal(err)
	}
	limitedID, err := limited.Save(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, db := range []*kf.Engine{left, right, archive} {
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
	archive = open(dir)
	recovered, err := m.Open(ctx, archive, resolvedID)
	if err != nil {
		t.Fatal(err)
	}
	if winner, _, err := recovered.Resolve(from, special); err != nil || winner != relation {
		t.Fatal(winner, err)
	}
	partial, err := m.Open(ctx, archive, limitedID)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := partial.Resolve(from, special); !errors.Is(err, ErrAmbiguous) {
		t.Fatal("lost untested rival", err)
	}
	changed := m
	changed.Revision = "changed"
	if _, err := changed.Open(ctx, archive, resolvedID); !errors.Is(err, belief.ErrInvalid) {
		t.Fatal(err)
	}
	reopened, err := branch.Open(ctx, archive, "main")
	if err != nil {
		t.Fatal(err)
	}
	restored, err := belief.FromBranch(ctx, archive, reopened, "reference", m.Program())
	if err != nil {
		t.Fatal(err)
	}
	witness, ok := restored.Explain(special)
	if !ok || witness.Pins[1].Key != key || witness.Pins[1].Seq != 2 {
		t.Fatal(witness)
	}
}
