package semantic

import (
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"testing"

	"github.com/ChronoBrew/KairosFlux/evidence"
)

type pageArchive map[string]evidence.Version

func (a pageArchive) GetVersion(k string, _ uint64) (evidence.Version, bool, error) {
	v, ok := a[k]
	return v, ok, nil
}
func (a pageArchive) PutVersionedIf(k string, _ uint64, p []byte, _ int64, _ string, _ uint32) (uint64, bool, error) {
	if _, ok := a[k]; ok {
		return 1, false, nil
	}
	a[k] = evidence.Version{LogicalKey: k, Seq: 1, Payload: p}
	return 1, true, nil
}

func TestSurveyPageLocality(t *testing.T) {
	a := pageArchive{}
	c := &column{counts: map[string]int{}}
	for i := range 100000 {
		c.counts[fmt.Sprint(i)] = 1
	}
	seal := func() savedColumn {
		v, err := c.persist(context.Background(), a)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	first := seal()
	before := len(a)
	if before < 100000/pageCapacity || first.Directory != seal().Directory {
		t.Fatal("unstable split")
	}
	c.setCount("303", 2)
	next := seal()
	if len(a) <= before || len(a) > before+4 {
		t.Fatal("unexpected page churn", before, len(a))
	}
	if _, err := next.restore(t.Context(), a); err != nil || !maps.Equal(c.counts, next.Tokens) {
		t.Fatal(err)
	}
	t.Logf("tokens=%d blocks=%d new=%d", len(c.counts), before, len(a)-before)
	delete(a, surveyPrefix+first.Directory)
	if _, err := first.restore(t.Context(), a); err == nil {
		t.Fatal("accepted missing page")
	}
}

func TestRadixDifferential(t *testing.T) {
	a := pageArchive{}
	c := &column{counts: map[string]int{}}
	rng := rand.New(rand.NewPCG(13, 29))
	for step := range 90 {
		// Alternate broad churn, narrow changes and collapse back to inline.
		if step%30 == 0 {
			for k := range c.counts {
				c.setCount(k, 0)
			}
			for i := range 120 {
				c.setCount(fmt.Sprint(i), 1)
			}
		} else {
			for range 1 + rng.IntN(350) {
				c.setCount(fmt.Sprint(rng.IntN(2000)), rng.IntN(4))
			}
		}
		got, err := c.persist(t.Context(), a)
		if err != nil {
			t.Fatal(step, err)
		}
		fresh := &column{counts: maps.Clone(c.counts)}
		want, err := fresh.persist(t.Context(), pageArchive{})
		if err != nil || got.Directory != want.Directory {
			t.Fatal("noncanonical split", step, err)
		}
		tree, err := got.restore(t.Context(), a)
		if err != nil || !maps.Equal(c.counts, got.Tokens) {
			t.Fatal("restore", step, err)
		}
		if step%3 == 0 {
			c = &column{tree: tree, counts: got.Tokens}
		}
	}
}

func TestLegacyHistogramUpgrade(t *testing.T) {
	a := pageArchive{}
	c := savedColumn{}
	for i := range 2 {
		chunk := map[string]int{}
		for j := range 100 {
			chunk[fmt.Sprint(100*i+j)] = 1
		}
		id, err := putSurvey(a, chunk)
		if err != nil {
			t.Fatal(err)
		}
		c.Pages = append(c.Pages, id)
	}
	tree, err := c.restore(t.Context(), a)
	if err != nil || tree != nil || len(c.Tokens) != 200 {
		t.Fatal(err)
	}
	next := &column{counts: c.Tokens}
	next.setCount("30", 2)
	upgraded, err := next.persist(t.Context(), a)
	if err != nil || upgraded.Directory == "" {
		t.Fatal(err)
	}
	if _, err := upgraded.restore(t.Context(), a); err != nil || upgraded.Tokens["30"] != 2 {
		t.Fatal(err)
	}
}
