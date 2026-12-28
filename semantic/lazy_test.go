package semantic

import (
	"fmt"
	"maps"
	"testing"
)

func TestLazyEdits(t *testing.T) {
	ctx := t.Context()
	a := pageArchive{}
	ref := map[string]int{}
	for i := range 12000 {
		ref[fmt.Sprint(i)] = 1
	}
	build := func() savedColumn {
		c := column{counts: maps.Clone(ref)}
		c.field.Usable = total(ref, 100000)
		c.field.Kinds = map[string]int{"term": c.field.Usable}
		col, err := c.persist(ctx, a)
		if err != nil {
			t.Fatal(err)
		}
		return col
	}
	col := build()
	for step := range 8 {
		c, err := col.open(ctx, a, "value", 100000)
		if err != nil || c.distinct() != len(ref) {
			t.Fatal(step, err)
		}
		if c.reader != nil && len(c.counts) != 0 {
			t.Fatal("eager opening")
		}
		change := func(k string, n int) {
			if err := c.load(ctx, k); err != nil || c.counts[k] != ref[k] {
				t.Fatal(k, err)
			}
			c.field.Usable += n - ref[k]
			c.setCount(k, n)
			if n == 0 {
				delete(ref, k)
			} else {
				ref[k] = n
			}
		}
		change("0", step+1)
		if step == 0 && len(c.counts) > pageCapacity {
			t.Fatal("extra leaf")
		}
		if step == 3 {
			for i := range 11870 {
				change(fmt.Sprint(i+1), 0)
			}
		}
		if step == 4 {
			for i := range 10 {
				change(fmt.Sprint(11871+i), 0)
			}
		}
		if step == 5 {
			for i := range 400 {
				change(fmt.Sprint(i+1), 1)
			}
		}
		c.field.Kinds["term"] = c.field.Usable
		col, err = c.persist(ctx, a)
		if err != nil {
			t.Fatal(err)
		}
		if want := build(); want.Directory != col.Directory {
			t.Fatal("noncanonical", step)
		}
		verify := col
		if _, err := verify.restore(ctx, a); err != nil || !maps.Equal(verify.Tokens, ref) {
			t.Fatal(step, err)
		}
	}
}

func TestDeferredDamage(t *testing.T) {
	a := pageArchive{}
	c := column{counts: map[string]int{}}
	for i := range 1000 {
		c.counts[fmt.Sprint(i)] = 1
	}
	c.field.Kinds = map[string]int{"term": 1000}
	c.field.Usable = 1000
	col, err := c.persist(t.Context(), a)
	if err != nil {
		t.Fatal(err)
	}
	node := c.tree
	for node.size > pageCapacity {
		node = node.children[0]
	}
	delete(a, SurveyBlockKey(node.id))
	opened, err := col.open(t.Context(), a, "term", 1000)
	if err != nil {
		t.Fatal(err)
	}
	if err := opened.load(t.Context(), node.keys[0]); err == nil {
		t.Fatal("silently accepted a missing leaf")
	}
}
