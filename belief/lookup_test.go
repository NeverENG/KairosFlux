package belief

import (
	"context"
	"math/rand"
	"reflect"
	"strconv"
	"testing"
)

func TestUnalignedLookupAgainstReplay(t *testing.T) {
	ctx := context.Background()
	f := fixture{memory{}, memory{}, memory{}}
	h := Hypothesis{Domain: "orders", Operator: "lookup", Revision: "1"}
	p := IndexedProgram{Program: Program{"lookup", "1", func([]byte) (Check, error) {
		return func(ctx context.Context, c *Case) (Verdict, error) {
			value, _ := c.Payload("orders")
			return c.Unique(string(value)), nil
		}, nil
	}}, Index: func(Hypothesis) (IndexSpec, error) {
		return IndexSpec{Source: "receipts", Extract: func(_ string, data []byte) (string, bool, error) { return string(data), true, nil }}, nil
	}}
	for i := range 24 {
		f.orders.set("o"+strconv.Itoa(i), strconv.Itoa(i%12))
	}
	policy := Policy{1, 1}
	b, err := Verify(ctx, f.store, f.snapshot(t, true), h, p, policy)
	if err != nil {
		t.Fatal(err)
	}
	if w, _ := b.Explain("o1"); w.Match.Count != 0 || w.Verdict != Contradicts {
		t.Fatal(w)
	}
	f.receipts.set("unrelated-key", "1")
	next, r, err := b.Advance(ctx, f.snapshot(t, true))
	if err != nil || len(r.Checked) != 2 {
		t.Fatal(err, r)
	}
	if w, _ := next.Explain("o1"); w.Verdict != Supports || w.Pins[1].Key != "unrelated-key" {
		t.Fatal(w)
	}
	if w, _ := b.Explain("o1"); w.Match.Count != 0 {
		t.Fatal("mutated old bucket")
	}
	b = next
	random := rand.New(rand.NewSource(901))
	for turn := range 100 {
		k := "r" + strconv.Itoa(random.Intn(12))
		if turn%7 == 0 {
			delete(f.receipts, k)
		} else if turn%11 == 0 {
			f.receipts.set(k, "")
		} else {
			f.receipts.set(k, strconv.Itoa(random.Intn(12)))
		}
		f.orders.set("o"+strconv.Itoa(random.Intn(24)), strconv.Itoa(random.Intn(12)))
		s := f.snapshot(t, turn%5 != 0)
		next, _, err = b.Advance(ctx, s)
		if err != nil {
			t.Fatal(turn, err)
		}
		full, err := Verify(ctx, f.store, s, h, p, policy)
		if err != nil {
			t.Fatal(err)
		}
		restored, err := Open(ctx, f.store, next.ID(), p)
		if err != nil {
			t.Fatal(turn, err)
		}
		for _, got := range []*Belief{next, restored} {
			if !reflect.DeepEqual(got.index.readers, full.index.readers) || got.result != full.result || !reflect.DeepEqual(got.rec.Trials, full.rec.Trials) || got.Receipt().Proof != full.Receipt().Proof {
				t.Fatal(turn, got.result, full.result)
			}
			for key := range f.orders {
				a, _ := got.Explain(key)
				z, _ := full.Explain(key)
				if !reflect.DeepEqual(a, z) {
					t.Fatal(turn, a, z)
				}
			}
		}
		b = next
	}
}
