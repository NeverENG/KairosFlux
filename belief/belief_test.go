package belief

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"

	"github.com/ChronoBrew/KairosFlux/evidence"
)

type memory map[string]evidence.Version

func (m memory) GetVersion(k string, n uint64) (evidence.Version, bool, error) {
	v, ok := m[k]
	return v, ok && v.Seq == n, nil
}
func (m memory) PutVersionedIf(k string, n uint64, b []byte, _ int64, _ string, _ uint32) (uint64, bool, error) {
	if n != m[k].Seq {
		return 0, false, nil
	}
	m[k] = evidence.Version{LogicalKey: k, Seq: n + 1, Payload: slices.Clone(b)}
	return n + 1, true, nil
}
func (m memory) set(k, value string) { m.PutVersionedIf(k, m[k].Seq, []byte(value), 0, "", 0) }

type fixture struct{ store, orders, receipts memory }

func (f fixture) snapshot(t testing.TB, complete bool) *evidence.Snapshot {
	t.Helper()
	var sources []evidence.Source
	for name, m := range map[string]memory{"orders": f.orders, "receipts": f.receipts} {
		c := evidence.Cut{Name: name, Position: "test", Complete: complete}
		for k, v := range m {
			c.Refs = append(c.Refs, evidence.Pin(k, v.Seq, v.Payload))
		}
		sources = append(sources, evidence.Source{Reader: m, Cut: c})
	}
	s, err := evidence.Capture(context.Background(), f.store, evidence.Scope{Name: "all", Until: 1}, sources...)
	if err != nil {
		t.Fatal(err)
	}
	return s
}
func keys(n int, validation bool) []string {
	var out []string
	for i := 0; len(out) < n; i++ {
		k := fmt.Sprintf("key%04d", i)
		if ValidationKey(k) == validation {
			out = append(out, k)
		}
	}
	return out
}
func TestVerdictLifecycle(t *testing.T) {
	f := fixture{memory{}, memory{}, memory{}}
	ctx := context.Background()
	training, test := keys(2, false), keys(1, true)[0]
	for _, k := range training {
		f.orders.set(k, "yes")
		f.receipts.set(k, "yes")
	}
	f.orders.set(test, "yes")
	calls := 0
	p := Program{"paid", "1", func([]byte) (Check, error) {
		return func(ctx context.Context, c *Case) (Verdict, error) {
			calls++
			a, _ := c.Payload("orders")
			if string(a) == "no" {
				return Outside, nil
			}
			r, _ := c.Payload("receipts")
			if string(r) == "yes" {
				return Supports, nil
			}
			return Contradicts, nil
		}, nil
	}}
	h := Hypothesis{Domain: "orders", Operator: "paid", Revision: "1"}
	policy := Policy{2, 1}
	b, err := Verify(ctx, f.store, f.snapshot(t, true), h, p, policy)
	if err != nil || b.result.State != Inconclusive || b.result.Validation.Unknown != 1 {
		t.Fatal(b, err)
	}
	first := b
	w, _ := b.Explain(test)
	if !slices.Equal(w.Missing, []string{"receipts"}) {
		t.Fatal(w)
	}
	step := func(complete bool, state State, n int) Impact {
		t.Helper()
		before := calls
		s := f.snapshot(t, complete)
		next, r, err := b.Advance(ctx, s)
		if err != nil || r.After != state || calls-before != n {
			t.Fatal(r, calls-before, err)
		}
		full, err := Verify(ctx, f.store, s, h, p, policy)
		if err != nil || !reflect.DeepEqual(full.rec.Trials, next.rec.Trials) || full.result != next.result {
			t.Fatal(next, full, err)
		}
		b = next
		return r
	}
	f.receipts.set(test, "no")
	step(true, Refuted, 1)
	challenged := b
	if ws := b.Counterexamples(1); len(ws) != 1 || ws[0].Key != test || len(ws[0].Pins) != 2 {
		t.Fatal(ws)
	}
	step(false, Refuted, 0)
	f.receipts.set(test, "yes")
	step(false, Inconclusive, 1)
	step(true, Supported, 0)
	f.receipts.set(test, "yes")
	if r := step(true, Supported, 0); len(r.Rebound) != 1 || r.Reused != 3 {
		t.Fatal(r)
	}
	if w, _ := b.Explain(test); w.Pins[1].Seq != 3 {
		t.Fatal(w)
	}
	f.orders.set(test, "no")
	step(true, Inconclusive, 1)
	f.receipts.set(test, "no")
	step(true, Inconclusive, 0)
	delete(f.orders, test)
	if r := step(true, Inconclusive, 0); len(r.Removed) != 1 {
		t.Fatal(r)
	}
	if first.result.Validation.Unknown != 1 || challenged.result.State != Refuted {
		t.Fatal("mutated history")
	}
	before := calls
	cur, err := Open(ctx, f.store, b.ID(), p)
	if err != nil {
		t.Fatal(err)
	}
	for cur.ParentID() != "" {
		prev, ok, err := cur.Previous(ctx)
		if !ok || err != nil {
			t.Fatal(err)
		}
		cur = prev
	}
	if cur.ID() != first.ID() || calls != before {
		t.Fatal(cur.ID(), calls)
	}
	p.Revision = "2"
	if _, err := Open(ctx, f.store, b.ID(), p); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	f.store[prefix+b.ID()].Payload[0] ^= 1
	if _, err := Open(ctx, f.store, b.ID(), p); !errors.Is(err, evidence.ErrEvidence) {
		t.Fatal(err)
	}
}
