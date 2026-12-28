package dependency

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"testing"
)

// Pages 0 and 2 change. A rule on page 2 dynamically chooses a predecessor
// on page 0 or the untouched page 1. Keep a short last page as well.
func TestPagedBranchPropagation(t *testing.T) {
	ctx := t.Context()
	in := memory{}.input(t, "1", true)
	id := in.Snapshot.ID()
	names := []string{"x", "y", "route"}
	input := func(x, y, route string) Input {
		values := map[string]Fields{}
		for i, value := range []string{x, y, route} {
			values[names[i]] = Fields{"v": []byte(value)}
		}
		return Input{Snapshot: in.Snapshot, Projections: []Projection{{id, values}}}
	}
	rules := make([]Rule, 3*nodesPerPage+1)
	for i := range rules {
		rules[i] = rule(strconv.Itoa(i), func(_ *View) string { return "fixed" })
	}
	for i, name := range names {
		rules[i*nodesPerPage] = rule(name, func(v *View) string {
			data, _ := v.Projected(name, "v")
			if name == "route" {
				return read(v, string(data))
			}
			return string(data)
		})
	}
	rules[2*nodesPerPage+1] = rule("reply", func(v *View) string { return read(v, "route") })
	rules[len(rules)-1] = rule("tail", func(v *View) string { return read(v, "reply") })
	g, err := Build(ctx, input("one", "one", "x"), rules...)
	if err != nil {
		t.Fatal(err)
	}
	next, r, err := g.Refresh(ctx, input("two", "one", "y"))
	if err != nil {
		t.Fatal(err)
	}
	ran(t, r, "x", "route")
	for i := range 4 {
		shared := &g.nodes.page(i)[0] == &next.nodes.page(i)[0]
		if shared != (i == 1 || i == 3) {
			t.Fatal("wrong page shared", i)
		}
	}
	changed, r, err := next.Refresh(ctx, input("two", "three", "y"))
	if err != nil {
		t.Fatal(err)
	}
	ran(t, r, "y", "route", "reply", "tail")
	assert := func(graph *Graph, want string) {
		t.Helper()
		_, err := graph.Observe(func(v *View) error {
			if read(v, "tail") != want {
				return errors.New("wrong tail value")
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	assert(changed, "three")
	assert(g, "one")
	assert(next, "one")
	archive := memory{}
	key, err := changed.Save(ctx, archive)
	if err != nil {
		t.Fatal(err)
	}
	restored, err := Restore(ctx, archive, key, input("two", "three", "y"), rules...)
	if err != nil || !reflect.DeepEqual(changed.nodes, restored.nodes) {
		t.Fatal("restore", err)
	}
	var wg sync.WaitGroup
	for i := range 64 {
		wg.Go(func() {
			value := strconv.Itoa(i)
			branch, _, err := restored.Refresh(ctx, input("two", value, "y"))
			if err != nil {
				t.Error(err)
				return
			}
			got, _ := branch.Get("tail", "v")
			if string(got) != value {
				t.Error("wrong branch", i)
			}
		})
	}
	wg.Wait()
	assert(restored, "three")
}

func TestPagedAbort(t *testing.T) {
	ctx := t.Context()
	in := memory{}.input(t, "1", true)
	id := in.Snapshot.ID()
	rules := make([]Rule, nodesPerPage+1)
	for i := range rules {
		rules[i] = rule(strconv.Itoa(i), func(v *View) string {
			data, _ := v.Projected("input", "v")
			return string(data)
		})
	}
	rejected := errors.New("reject")
	rules[nodesPerPage] = Rule{"reject", "1", func(_ context.Context, v *View) (Fields, error) {
		if read(v, "0") != "" {
			return nil, rejected
		}
		return nil, nil
	}}
	g, err := Build(ctx, in, rules...)
	if err != nil {
		t.Fatal(err)
	}
	patch := ProjectionDelta{id, id, map[string]Fields{"input": {"v": {1}}}}
	if next, r, err := g.Apply(ctx, in.Snapshot, patch); !errors.Is(err, rejected) || next != nil || len(r.Steps) != 0 {
		t.Fatal("partial publication", err)
	}
	for i := range nodesPerPage {
		if v, ok := g.Get(strconv.Itoa(i), "v"); !ok || len(v) != 0 {
			t.Fatal("mutated original page", i)
		}
	}
}

func TestSparseBlockIsolation(t *testing.T) {
	n := 3*nodesPerPage*pagesPerBlock + 1
	src := newNodePages(n)
	dst := slices.Clone(src)
	last := -1
	for _, page := range []int{0, pagesPerBlock - 1, 2 * pagesPerBlock, 3 * pagesPerBlock} {
		dst.detach(page, last)
		dst.set(page*nodesPerPage, node{Values: Fields{"v": {1}}})
		last = page
	}
	for i := range n {
		changed := i == 0 || i == (pagesPerBlock-1)*nodesPerPage || i == 2*pagesPerBlock*nodesPerPage || i == n-1
		if src.at(i).Values != nil || (dst.at(i).Values != nil) != changed {
			t.Fatal(i)
		}
	}
	if &src[1][0] != &dst[1][0] || &src[0][0] == &dst[0][0] {
		t.Fatal("directory sharing")
	}
}
