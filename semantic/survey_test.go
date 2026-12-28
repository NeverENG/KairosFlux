package semantic_test

import (
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/semantic"
)

func TestSurveyDeltas(t *testing.T) {
	ctx := t.Context()
	base, db := dataset(t, "billing", "")
	model := semantic.KV()
	decode := model.Decode
	calls := 0
	failure := errors.New("bad revision")
	model.Decode = func(source, key string, raw []byte) (string, map[string]semantic.Scalar, error) {
		calls++
		if string(raw) == "broken" {
			return "", nil, failure
		}
		return decode(source, key, raw)
	}
	survey := model.Survey("billing", 2)
	check := func(s *evidence.Snapshot, want int) semantic.Catalog {
		t.Helper()
		calls = 0
		got, delta, err := survey.Advance(ctx, s)
		if err != nil {
			t.Fatal(err)
		}
		full, err := semantic.KV().Discover(ctx, s, "billing", 2)
		if err != nil || !reflect.DeepEqual(got, full) {
			t.Fatal("full discovery differs", err)
		}
		t.Logf("delta=%d decoded=%d", len(delta.Changes), calls)
		if want >= 0 && calls != want {
			t.Fatal(calls, want)
		}
		return got
	}
	update := func(prev *evidence.Snapshot, seq uint64, data string) *evidence.Snapshot {
		t.Helper()
		const key = "acct/X900"
		v, ok, err := db.PutVersionedIf(key, seq-1, []byte(data), 1, "test", 1)
		if err != nil || !ok || v != seq {
			t.Fatal(v, err)
		}
		var inputs []evidence.Source
		for _, cut := range prev.Cuts() {
			if cut.Name == account.Source {
				cut.Position = fmt.Sprint(seq)
				for j, r := range cut.Refs {
					if r.Key == key {
						cut.Refs[j] = evidence.Pin(key, seq, []byte(data))
					}
				}
			}
			inputs = append(inputs, evidence.Source{Cut: cut, Reader: db})
		}
		next, err := prev.Advance(ctx, db, inputs...)
		if err != nil {
			t.Fatal(err)
		}
		return next
	}
	first := check(base, -1)
	id, err := survey.Save(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	calls = 0
	survey, restored, err := model.RestoreSurvey(ctx, db, id, base)
	if err != nil || calls != 0 || !reflect.DeepEqual(restored, first) {
		t.Fatal(err, calls)
	}
	if again, err := survey.Save(ctx, db); err != nil || again != id {
		t.Fatal("noncanonical checkpoint", err)
	}
	restored.Entities[0].Fields[0].Kinds["mutated"] = 100
	same := update(base, 2, "{}")
	if _, _, err := model.RestoreSurvey(ctx, db, id, same); !errors.Is(err, semantic.ErrCutMismatch) {
		t.Fatal(err)
	}
	check(same, 0)
	changed := update(same, 3, `{"status":"healthy"}`)
	check(changed, 2)
	bad := update(changed, 4, "broken")
	if _, _, err := survey.Advance(ctx, bad); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if _, err := survey.Save(ctx, db); err == nil {
		t.Fatal("saved interrupted update")
	}
	recovered := update(bad, 5, `{"status":17}`)
	check(recovered, -1)
	check(update(recovered, 6, "{}"), 2)
}
