package branch_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/branch"
	"github.com/ChronoBrew/KairosFlux/dependency"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

var ctx = context.Background()

type fixture struct {
	db    *kf.Engine
	opts  kf.Options
	rules []dependency.Rule
	root  *branch.Branch
}

func setup(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{opts: kf.Options{DataDir: t.TempDir()}}
	var err error
	f.db, err = kf.NewEmbedded(f.opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.db.Close() })
	payload := []byte("ok")
	n, err := f.db.PutVersioned("x", payload, 1, "test", 1)
	if err != nil {
		t.Fatal(err)
	}
	s, err := evidence.Capture(ctx, f.db, evidence.Scope{Name: "scope", Until: 10}, evidence.Source{
		Cut: evidence.Cut{Name: "data", Position: "1", Complete: true, Refs: []evidence.Ref{evidence.Pin("x", n, payload)}}, Reader: f.db})
	if err != nil {
		t.Fatal(err)
	}
	f.rules = []dependency.Rule{
		{ID: "decision", Revision: "1", Eval: func(ctx context.Context, v *dependency.View) (dependency.Fields, error) {
			a, _ := v.Projected(branch.Space, "a")
			b, _ := v.Projected(branch.Space, "b")
			if string(a) == "invalid" {
				return nil, errors.New("invalid decision")
			}
			return dependency.Fields{"pass": []byte(fmt.Sprint(string(a) == "yes" && string(b) == "yes")), "a": a}, nil
		}},
		{ID: "report", Revision: "1", Eval: func(ctx context.Context, v *dependency.View) (dependency.Fields, error) {
			flag, _ := v.Get("decision", "pass")
			return dependency.Fields{"text": flag}, nil
		}},
	}
	f.root, err = branch.Create(ctx, f.db, "main", "owner", dependency.Input{Snapshot: s}, f.rules...)
	if err != nil {
		t.Fatal(err)
	}
	return f
}
func fork(t *testing.T, b *branch.Branch, name string) *branch.Branch {
	t.Helper()
	n, err := b.Fork(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	return n
}
func edit(t *testing.T, b *branch.Branch, e branch.Edit, read func(*dependency.View)) *branch.Plan {
	t.Helper()
	p, err := b.Edit(ctx, "agent", func(v *dependency.View) ([]branch.Edit, error) {
		if read != nil {
			read(v)
		}
		return []branch.Edit{e}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return p
}
func apply(t *testing.T, p *branch.Plan) *branch.Branch {
	t.Helper()
	b, err := p.Apply(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
func set(t *testing.T, b *branch.Branch, k, v string) *branch.Branch {
	t.Helper()
	return apply(t, edit(t, b, branch.Edit{Key: k, Value: []byte(v)}, nil))
}
func preview(t *testing.T, b, other *branch.Branch) *branch.Plan {
	t.Helper()
	p, err := b.Preview(ctx, other, "reviewer")
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestCombinedOutcomeAndReopen(t *testing.T) {
	f := setup(t)
	a := set(t, f.root, "a", "yes")
	b := set(t, fork(t, f.root, "research"), "b", "yes")
	if _, ok := a.Get("b"); ok {
		t.Fatal("branch leak")
	}
	plan := preview(t, a, b)
	if plan.Base != f.root.ID() || len(plan.Combined) != 2 || len(plan.Impact.Steps) != 2 || len(plan.Conflicts) != 0 {
		t.Fatal(plan.ChangeSet)
	}
	t.Logf("new combined outputs: %v", plan.Combined)
	plan.Combined = nil
	plan.Changes[0].After.Value[0] = 'x'
	if _, err := plan.Apply(ctx); !errors.Is(err, branch.ErrReview) {
		t.Fatal(err)
	}
	if _, err := a.PublishForks(ctx, []branch.ForkPlan{{Name: "review-bypass", Plan: plan}}, true); !errors.Is(err, branch.ErrReview) {
		t.Fatal(err)
	}
	current, err := branch.Open(ctx, f.db, "main", f.rules...)
	if err != nil || current.ID() != a.ID() {
		t.Fatal(err)
	}
	merged, err := plan.ApplyReviewed(ctx)
	if err != nil || !slices.Equal(merged.Parents(), []string{a.ID(), b.ID()}) {
		t.Fatal(err)
	}
	if err := f.db.Close(); err != nil {
		t.Fatal(err)
	}
	f.db, err = kf.Open(f.opts)
	if err != nil {
		t.Fatal(err)
	}
	rules := slices.Clone(f.rules)
	rules[0].Eval = func(context.Context, *dependency.View) (dependency.Fields, error) {
		t.Fatal("re-evaluated on restore")
		return nil, nil
	}
	restored, err := branch.Open(ctx, f.db, "main", rules...)
	if err != nil || restored.ID() != merged.ID() {
		t.Fatal(err)
	}
	if v, _ := restored.Graph().Get("report", "text"); string(v) != "true" {
		t.Fatal(string(v))
	}
	if v, _ := restored.Get("b"); string(v) != "yes" {
		t.Fatal(string(v))
	}
	other, err := branch.Open(ctx, f.db, "research", f.rules...)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := restored.Preview(ctx, other, "agent"); !errors.Is(err, branch.ErrAlreadyMerged) {
		t.Fatal(err)
	}
	update := set(t, other, "note", "next")
	p := preview(t, restored, update)
	if p.Base != other.ID() || len(p.Changes) != 1 || p.Impact.Reused != 2 {
		t.Fatal(p.ChangeSet)
	}
	apply(t, p)
}

func TestDecisionConflicts(t *testing.T) {
	f := setup(t)
	a := set(t, f.root, "a", "yes")
	other := fork(t, f.root, "other")
	claim := branch.Edit{Key: "note", Value: []byte("depends on a")}
	other = apply(t, edit(t, other, claim, func(v *dependency.View) {
		v.Get("decision", "a")
		v.Projected(branch.Space, "a")
		v.Pin("data", "x")
	}))
	for _, p := range []*branch.Plan{preview(t, a, other), preview(t, other, a)} {
		if len(p.Conflicts) != 2 || p.Conflicts[0].Key != "note" || p.Conflicts[0].Premise == nil {
			t.Fatal(p.ChangeSet)
		}
		p.Conflicts = nil
		if _, err := p.ApplyReviewed(ctx); !errors.Is(err, branch.ErrConflict) {
			t.Fatal(err)
		}
	}
	untouched := apply(t, edit(t, fork(t, f.root, "pass-only"), claim, func(v *dependency.View) { v.Get("decision", "pass") }))
	p := preview(t, a, untouched)
	if len(p.Conflicts) != 0 || p.Impact.Reused != 2 {
		t.Fatal(p.ChangeSet)
	}
	apply(t, p)
}

func TestWritesAndCAS(t *testing.T) {
	f := setup(t)
	base := set(t, f.root, "k", "base")
	a := set(t, base, "k", "left")
	b := apply(t, edit(t, fork(t, base, "other"), branch.Edit{Key: "k", Delete: true}, nil))
	p := preview(t, a, b)
	if len(p.Conflicts) != 1 || p.Candidate() != nil || !p.Conflicts[0].Source.Delete {
		t.Fatal(p.ChangeSet)
	}
	if _, err := p.ApplyReviewed(ctx); !errors.Is(err, branch.ErrConflict) {
		t.Fatal(err)
	}
	same := fork(t, base, "same")
	identical := set(t, same, "k", "left")
	if identical.ID() != a.ID() {
		t.Fatal("identical commit not deduplicated")
	}
	both := set(t, identical, "extra", "yes")
	p = preview(t, a, both)
	if len(p.Conflicts) != 0 || len(p.Impact.Steps) != 0 {
		t.Fatal(p.ChangeSet)
	}
	stale := edit(t, a, branch.Edit{Key: "new"}, nil)
	var wg sync.WaitGroup
	results := make(chan error, 2)
	for _, plan := range []*branch.Plan{stale, p} {
		wg.Go(func() { _, err := plan.Apply(ctx); results <- err })
	}
	wg.Wait()
	x, y := <-results, <-results
	if !((x == nil && errors.Is(y, branch.ErrStale)) || (y == nil && errors.Is(x, branch.ErrStale))) {
		t.Fatal(x, y)
	}
}

func TestInvalidOrCancelledDecision(t *testing.T) {
	f := setup(t)
	if _, err := f.root.Edit(ctx, "actor", func(v *dependency.View) ([]branch.Edit, error) {
		return []branch.Edit{{Key: "a", Value: []byte("invalid")}}, nil
	}); err == nil {
		t.Fatal("bad rule result")
	}
	p := edit(t, f.root, branch.Edit{Key: "empty", Value: []byte{}}, nil)
	stop, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := p.Apply(stop); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	n := apply(t, p)
	if v, ok := n.Get("empty"); !ok || len(v) != 0 {
		t.Fatal("empty mistaken for delete")
	}
	if _, err := f.root.Fork(ctx, "main"); !errors.Is(err, branch.ErrStale) {
		t.Fatal(err)
	}
}

func TestResolveAndRevalidate(t *testing.T) {
	f := setup(t)
	left := set(t, f.root, "a", "yes")
	right := set(t, fork(t, f.root, "right"), "a", "no")
	right = apply(t, edit(t, right, branch.Edit{Key: "note", Value: []byte("no")}, func(v *dependency.View) { v.Get("decision", "a") }))
	p := preview(t, left, right)
	if len(p.Conflicts) != 1 || p.Conflicts[0].Key != "a" {
		t.Fatal(p.ChangeSet)
	}
	p, err := left.PreviewWith(ctx, right, "review", map[string]branch.Choice{"a": branch.KeepTarget})
	if err != nil || len(p.Applied) != 1 || len(p.Conflicts) != 1 || p.Conflicts[0].Key != "note" || p.Conflicts[0].Premise == nil {
		t.Fatal(err, p)
	}
	if _, err := p.ApplyReviewed(ctx); !errors.Is(err, branch.ErrConflict) {
		t.Fatal(err)
	}
	p, err = left.PreviewWith(ctx, right, "review", map[string]branch.Choice{"a": branch.TakeSource})
	if err != nil || len(p.Conflicts) != 0 || len(p.Applied) != 2 {
		t.Fatal(err, p)
	}
	merged := apply(t, p)
	if v, _ := merged.Get("a"); string(v) != "no" {
		t.Fatal(v)
	}
	if _, err := left.PreviewWith(ctx, right, "review", map[string]branch.Choice{"unknown": branch.KeepTarget}); !errors.Is(err, branch.ErrInvalid) {
		t.Fatal(err)
	}
}

func TestRejectCrissCrossAndStalePlan(t *testing.T) {
	f := setup(t)
	a := set(t, f.root, "x", "one")
	b := set(t, fork(t, f.root, "other"), "y", "two")
	ab := preview(t, a, b)
	ba := preview(t, b, a)
	l, r := apply(t, ab), apply(t, ba)
	if _, err := l.Preview(ctx, r, "merge"); !errors.Is(err, branch.ErrBase) {
		t.Fatal(err)
	}
	if _, err := ab.ApplyReviewed(ctx); !errors.Is(err, branch.ErrStale) {
		t.Fatal(err)
	}
}

func TestDetachedHistory(t *testing.T) {
	f := setup(t)
	old := apply(t, edit(t, f.root, branch.Edit{Key: "note", Value: []byte("old")}, func(v *dependency.View) { v.Pin("data", "x") }))
	current := set(t, old, "note", "new")
	historical, err := branch.Checkout(ctx, f.db, old.ID(), f.rules...)
	if err != nil {
		t.Fatal(err)
	}
	if got := historical.Claim("note"); got == nil || len(got.Reads) != 1 || got.Reads[0].Kind != dependency.Version {
		t.Fatal(got)
	}
	if _, err := edit(t, historical, branch.Edit{Key: "other"}, nil).Apply(ctx); !errors.Is(err, branch.ErrInvalid) {
		t.Fatal(err)
	}
	b := fork(t, historical, "old")
	if v, _ := b.Get("note"); string(v) != "old" {
		t.Fatal(string(v))
	}
	reopened, err := branch.Open(ctx, f.db, "main", f.rules...)
	if err != nil || reopened.ID() != current.ID() {
		t.Fatal(err)
	}
}

func TestRewireWithEqualAnswer(t *testing.T) {
	f := setup(t)
	s, err := evidence.Open(ctx, f.db, f.root.Graph().SnapshotID())
	if err != nil {
		t.Fatal(err)
	}
	rule := dependency.Rule{ID: "policy", Revision: "1", Eval: func(ctx context.Context, v *dependency.View) (dependency.Fields, error) {
		key, ok := v.Projected(branch.Space, "policy")
		if !ok {
			key = []byte("A")
		}
		b, _ := v.Projected(branch.Space, string(key))
		return dependency.Fields{"signal": b}, nil
	}}
	root, err := branch.Create(ctx, f.db, "policy", "owner", dependency.Input{Snapshot: s}, rule)
	if err != nil {
		t.Fatal(err)
	}
	base := set(t, set(t, root, "A", "7"), "B", "7")
	research := set(t, fork(t, base, "research"), "policy", "B")
	p := preview(t, base, research)
	if len(p.Rewired) != 1 || len(p.Impact.Steps) != 1 || len(p.Impact.Steps[0].Changed) != 0 {
		t.Fatal(p.ChangeSet)
	}
	merged := apply(t, p)
	later, err := branch.Open(ctx, f.db, merged.Name(), rule)
	if err != nil {
		t.Fatal(err)
	}
	if p := edit(t, later, branch.Edit{Key: "A", Value: []byte("8")}, nil); len(p.Impact.Steps) != 0 {
		t.Fatal(p.ChangeSet)
	}
	if p := edit(t, later, branch.Edit{Key: "B", Value: []byte("8")}, nil); len(p.Impact.Steps) != 1 {
		t.Fatal(p.ChangeSet)
	}
}

type interruptedForkStore struct {
	branch.Store
	writes int
	fail   error
}

func (s *interruptedForkStore) PutVersionedIf(k string, seq uint64, raw []byte, at int64, source string, version uint32) (uint64, bool, error) {
	if strings.HasPrefix(k, "kf:branch:v1:head:") {
		s.writes++
		if s.writes == 2 {
			return 0, false, s.fail
		}
	}
	return s.Store.PutVersionedIf(k, seq, raw, at, source, version)
}

func TestPublishForksRetry(t *testing.T) {
	f := setup(t)
	store := &interruptedForkStore{Store: f.db, fail: errors.New("interrupted")}
	root, err := branch.Open(ctx, store, "main", f.rules...)
	if err != nil {
		t.Fatal(err)
	}
	plans := []branch.ForkPlan{
		{Name: "left", Plan: edit(t, root, branch.Edit{Key: "a", Value: []byte("yes")}, nil)},
		{Name: "right", Plan: edit(t, root, branch.Edit{Key: "b", Value: []byte("yes")}, nil)},
	}
	got, err := root.PublishForks(ctx, plans, false)
	if !errors.Is(err, store.fail) || len(got) != 1 {
		t.Fatal(err, got)
	}
	if value, ok := got[0].Get("a"); !ok || string(value) != "yes" {
		t.Fatal("empty fork")
	}
	if _, err := branch.Open(ctx, store, "right", f.rules...); !errors.Is(err, branch.ErrInvalid) {
		t.Fatal(err)
	}
	if _, err := root.PublishForks(ctx, plans, false); !errors.Is(err, branch.ErrStale) {
		t.Fatal(err)
	}
	recovered, err := root.PublishForks(ctx, plans, true)
	if err != nil || len(recovered) != 2 || recovered[0].ID() != got[0].ID() || store.writes != 3 {
		t.Fatal(err, store.writes)
	}
	again, err := root.PublishForks(ctx, plans, true)
	if err != nil || store.writes != 3 {
		t.Fatal(err, store.writes)
	}
	for i, b := range again {
		reloaded, err := branch.Open(ctx, store, plans[i].Name, f.rules...)
		if err != nil || reloaded.ID() != b.ID() || !slices.Equal(b.Parents(), []string{root.ID()}) {
			t.Fatal("wrong ancestry", err)
		}
	}
	advanced := set(t, again[1], "extra", "user")
	plans[0].Name = "unused"
	if heads, err := root.PublishForks(ctx, plans, true); !errors.Is(err, branch.ErrStale) || len(heads) != 0 || store.writes != 4 {
		t.Fatal(err, store.writes)
	}
	check, err := branch.Open(ctx, store, "right", f.rules...)
	if err != nil || check.ID() != advanced.ID() {
		t.Fatal("moved user branch", err)
	}
	main, err := branch.Open(ctx, store, "main", f.rules...)
	if err != nil || main.ID() != root.ID() {
		t.Fatal("moved root", err)
	}
}

func TestPublishForksConcurrentRetry(t *testing.T) {
	f := setup(t)
	plans := []branch.ForkPlan{
		{Name: "left", Plan: edit(t, f.root, branch.Edit{Key: "a", Value: []byte("yes")}, nil)},
		{Name: "right", Plan: edit(t, f.root, branch.Edit{Key: "b", Value: []byte("yes")}, nil)},
	}
	type result struct {
		heads []*branch.Branch
		err   error
	}
	results := make(chan result, 2)
	start := make(chan struct{})
	for range 2 {
		go func() {
			<-start
			heads, err := f.root.PublishForks(ctx, plans, true)
			results <- result{heads, err}
		}()
	}
	close(start)
	one, two := <-results, <-results
	if one.err != nil || two.err != nil || len(one.heads) != 2 || len(two.heads) != 2 {
		t.Fatal(one.err, two.err)
	}
	for i, b := range one.heads {
		if b.ID() != two.heads[i].ID() {
			t.Fatal("concurrent retry diverged")
		}
	}
}
