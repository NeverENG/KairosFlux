package storage

import (
	"fmt"
	"reflect"
	"testing"
)

func TestTermFenceVisibility(t *testing.T) {
	p := wordIndex()
	p.Anchor = func(k []byte) string { return "ptr/" + string(k) }
	p.Visible = func(_, _, a []byte) (bool, error) { return string(a) == "active", nil }
	db := NewEngine(Options{Dir: t.TempDir(), Projection: p})
	defer db.Close()
	c := db.TrackTerms(p.Revision, "red")
	put := func(k, v string) {
		t.Helper()
		if err := db.Put([]byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	check := func(want int, reuse bool) {
		t.Helper()
		got, s, err := c.Read(t.Context())
		truth, _, freshErr := db.LookupTerms(t.Context(), p.Revision, "red")
		if err != nil || freshErr != nil || len(got) != want || s.ReusedResult != reuse || len(got) != len(truth) || (want > 0 && !reflect.DeepEqual(got, truth)) {
			t.Fatal(got, s, err, truth, freshErr)
		}
	}
	check(0, false)
	put("other", "blue")
	check(0, true)
	// An unpublished physical candidate makes the absent pointer a dependency.
	put("v", "red")
	check(0, false)
	put("other", "blue")
	check(0, true)
	put("ptr/v", "active")
	check(1, false)
	for i := range 3 * termWindow {
		put(fmt.Sprint(i), "blue")
		check(1, true)
	}
	put("v", "blue")
	check(0, false)
	put("v", "red")
	check(1, false)
	db.Flush()
	check(1, true)
	if err := db.Delete([]byte("ptr/v")); err != nil {
		t.Fatal(err)
	}
	check(0, false)
	put("ptr/v", "active")
	check(1, false)
	if err := db.Delete([]byte("v")); err != nil {
		t.Fatal(err)
	}
	check(0, false)
}

func TestTermFenceWindow(t *testing.T) {
	p := wordIndex()
	db := NewEngine(Options{Dir: t.TempDir(), Projection: p})
	defer db.Close()
	c := db.TrackTerms(p.Revision, "red")
	check := func(n int, reuse bool) {
		t.Helper()
		rows, s, err := c.Read(t.Context())
		if err != nil || len(rows) != n || s.ReusedResult != reuse {
			t.Fatal(rows, s, err)
		}
	}
	change := func(n int) {
		for range n {
			if err := db.Delete([]byte("other")); err != nil {
				t.Fatal(err)
			}
		}
	}
	check(0, false)
	change(termWindow)
	check(0, true)
	if err := db.Put([]byte("v"), []byte("red")); err != nil {
		t.Fatal(err)
	}
	change(termWindow)
	check(1, false)
	change(termWindow + 1)
	check(1, false)
	// A damaged projection cannot act as an exclusion.
	f := c.prev.Load().fence
	if !f.affected(termChange{terms: signature{^uint64(0), ^uint64(0)}}) || !f.affected(termChange{key: f.keys[0]}) {
		t.Fatal("false exclusion")
	}
}

func TestTermFenceWithoutPrefix(t *testing.T) {
	db := NewEngine(Options{Dir: t.TempDir(), Projection: wordIndex()})
	defer db.Close()
	// Many signature hits can exceed the prefix limit despite one exact row.
	p := probe{hits: map[string][]byte{"k": make([]byte, 4<<20)}}
	p.want.add("red")
	if retain(p.hits) != nil {
		t.Fatal("expected dropped prefix")
	}
	prev := termPrefix{fence: p.fence(), view: termView{db.sst.untracked.Load(), 0}}
	if err := db.Delete([]byte("other")); err != nil {
		t.Fatal(err)
	}
	if !db.unchanged(&prev, termView{prev.view.untracked, db.termEpoch}) {
		t.Fatal("unrelated update")
	}
	if err := db.Delete([]byte("k")); err != nil {
		t.Fatal(err)
	}
	if db.unchanged(&prev, termView{prev.view.untracked, db.termEpoch}) {
		t.Fatal("missed deletion")
	}
}
