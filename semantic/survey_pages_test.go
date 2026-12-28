package semantic

import (
	"context"
	"fmt"
	"maps"
	"slices"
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
		v, err := sealColumn(context.Background(), a, c)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	first := seal()
	before := len(a)
	if before < 100000/pageCapacity || !slices.Equal(first.Pages, seal().Pages) {
		t.Fatal("unstable split")
	}
	c.counts["303"]++
	next := seal()
	if len(a) != before+1 {
		t.Fatal("unexpected page churn", before, len(a))
	}
	if err := next.expand(t.Context(), a); err != nil || !maps.Equal(c.counts, next.Tokens) {
		t.Fatal(err)
	}
	t.Logf("tokens=%d pages=%d reused=%d new=%d", len(c.counts), before, before-1, len(a)-before)
	delete(a, surveyPrefix+first.Pages[0])
	if err := first.expand(t.Context(), a); err == nil {
		t.Fatal("accepted missing page")
	}
}
