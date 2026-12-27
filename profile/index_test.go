package profile

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"reflect"
	"testing"

	"github.com/ChronoBrew/KairosFlux/evidence"
)

type testArchive map[string]Version

func (a testArchive) GetVersion(k string, n uint64) (Version, bool, error) {
	v, ok := a[k]
	return v, ok && v.Seq == n, nil
}
func (a testArchive) PutVersionedIf(k string, n uint64, b []byte, _ int64, _ string, _ uint32) (uint64, bool, error) {
	if a[k].Seq != n {
		return 0, false, nil
	}
	a[k] = Version{LogicalKey: k, Seq: n + 1, Payload: b}
	return n + 1, true, nil
}

var flow = Definition{Revision: "v1", Steps: []string{"A", "B"}, Decode: func(b []byte) (Event, error) {
	var e Event
	err := json.Unmarshal(b, &e)
	return e, err
}}

func (a testArchive) set(k string, g Group, at int64, kind string) {
	b, _ := json.Marshal(Event{Group: g, At: at, Kind: kind, Unknown: kind == ""})
	a[k] = Version{LogicalKey: k, Seq: a[k].Seq + 1, Payload: b}
}

func (a testArchive) capture(t *testing.T, complete bool) *evidence.Snapshot {
	t.Helper()
	c := evidence.Cut{Name: "events", Position: "fixture", Complete: complete}
	for k, v := range a {
		c.Refs = append(c.Refs, Pin(k, v.Seq, v.Payload))
	}
	s, err := evidence.Capture(context.Background(), testArchive{}, evidence.Scope{Name: "all", From: 0, Until: 100}, evidence.Source{Cut: c, Reader: a})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestProofAndTransitionHaveDifferentLifetimes(t *testing.T) {
	a := testArchive{}
	g, h := Group{Subject: "u"}, Group{Subject: "v"}
	a.set("a", g, 10, "A")
	a.set("b", g, 20, "B")
	a.set("z", h, 30, "X")
	x, err := Build(a.capture(t, true), flow, 2)
	if err != nil {
		t.Fatal(err)
	}
	refresh := func(complete bool) Report {
		next, r, err := x.Refresh(a.capture(t, complete))
		if err != nil {
			t.Fatal(err)
		}
		x = next
		return r
	}
	first := x
	a.set("early", g, 5, "A")
	r := refresh(true)
	if i := r.Groups[g]; i.ProofInvalidated || i.ValueChanged || !i.WitnessChanged || i.ReusedRows != 2 || i.RebuiltRows != 1 || r.Decoded != 1 || len(r.Groups) != 1 {
		t.Fatal(r)
	}
	a.set("b", g, 21, "B")
	r = refresh(true)
	if i := r.Groups[g]; !i.ProofInvalidated || i.ValueChanged || !i.WitnessChanged || i.ReusedRows != 3 || x.Result(g).Certain[1].Ref.Seq != 2 {
		t.Fatal(r)
	}
	a.set("b", h, 21, "B")
	r = refresh(true)
	if len(r.Groups) != 2 || !r.Groups[g].ValueChanged || x.Result(g).Value != False || first.Result(g).Value != True {
		t.Fatal(r)
	}
	r = refresh(false)
	if !r.CoverageChanged || r.Decoded != 0 || r.Groups[g].ReusedRows != 2 || x.Result(g).Value != Unknown {
		t.Fatal(r)
	}
}

func TestRefreshMatchesIndependentFullReplay(t *testing.T) {
	rng := rand.New(rand.NewSource(2718))
	groups := []Group{{Subject: "x"}, {Subject: "y"}, {Subject: "z"}}
	a := testArchive{}
	x, err := Build(a.capture(t, true), flow, 4)
	if err != nil {
		t.Fatal(err)
	}
	for turn := range 500 {
		id := rng.Intn(40)
		k := fmt.Sprint(id)
		if rng.Intn(5) == 0 {
			delete(a, k)
		} else {
			a.set(k, groups[rng.Intn(3)], int64(id+40*(rng.Intn(4)-1)), []string{"A", "B", "X", ""}[rng.Intn(4)])
		}
		complete := rng.Intn(5) > 0
		next, _, err := x.Refresh(a.capture(t, complete))
		if err != nil {
			t.Fatal(turn, err)
		}
		for _, g := range groups {
			in := Input{Group: g, From: 0, Until: 100, Complete: complete}
			for key, v := range a {
				e, _ := flow.Decode(v.Payload)
				if e.Group == g && e.At >= 0 && e.At < 100 {
					in.Refs = append(in.Refs, Pin(key, v.Seq, v.Payload))
				}
			}
			p, err := Load(a, flow, in)
			if err != nil {
				t.Fatal(err)
			}
			want, err := p.Replay()
			if err != nil {
				t.Fatal(err)
			}
			for _, ms := range [][]Match{want.Certain, want.Possible} {
				for j := range ms {
					ms[j].Ref.Source = "events"
				}
			}
			if got := next.Result(g); !reflect.DeepEqual(got, want) {
				t.Fatalf("turn %d got %+v want %+v", turn, got, want)
			}
		}
		x = next
	}
}

func TestLocalizedRevision(t *testing.T) {
	const n = 4096
	g := Group{Subject: "g"}
	a := testArchive{}
	for i := range n {
		b, _ := json.Marshal(Event{Group: g, At: 1, Order: uint64(i), Kind: "A"})
		key := fmt.Sprint(i)
		a[key] = Version{LogicalKey: key, Seq: 1, Payload: b}
	}
	x, err := Build(a.capture(t, true), flow, 64)
	if err != nil {
		t.Fatal(err)
	}
	v := a["2048"]
	v.Payload, _ = json.Marshal(Event{Group: g, At: 1, Order: 2048, Kind: "B"})
	v.Seq++
	a["2048"] = v
	next, r, err := x.Refresh(a.capture(t, true))
	if err != nil {
		t.Fatal(err)
	}
	i := r.Groups[g]
	t.Logf("decoded=%d reused=%d rebuilt=%d %s -> %s", r.Decoded, i.ReusedRows, i.RebuiltRows, x.Result(g).Value, next.Result(g).Value)
	if r.Decoded != 1 || i.ReusedRows != 4032 || i.RebuiltRows != 64 || !i.ProofInvalidated || next.Result(g).Value != True || x.Result(g).Value != False {
		t.Fatal(i)
	}
}
