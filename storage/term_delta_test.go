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

// A fast reader advances its watermark while the slow reader misses three
// waves. Both must detect an anchor withdrawal at the oldest retained slot.
func TestTermFenceBurst(t *testing.T) {
	p := wordIndex()
	p.Anchor = func([]byte) string { return "head" }
	p.Visible = func(_, _, head []byte) (bool, error) { return string(head) == "present", nil }
	db := NewEngine(Options{Dir: t.TempDir(), Projection: p})
	defer db.Close()
	put := func(k, v string) {
		if err := db.Put([]byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	pad := func(n int) {
		for range n {
			put("unrelated", "blue")
		}
	}
	put("candidate", "red")
	put("head", "present")
	db.Flush()
	fast := db.TrackTerms(p.Revision, "red")
	slow := db.TrackTerms(p.Revision, "red")
	read := func(c *TermCursor, n int, reuse bool) {
		t.Helper()
		rows, s, err := c.Read(t.Context())
		if err != nil || len(rows) != n || s.ReusedResult != reuse {
			t.Fatal(n, reuse, rows, s, err)
		}
	}
	read(fast, 1, false)
	read(slow, 1, false)
	for range 3 {
		pad(128)
		read(fast, 1, true)
	}
	read(slow, 1, true)
	if err := db.Delete([]byte("head")); err != nil {
		t.Fatal(err)
	}
	pad(termWindow - 1)
	read(slow, 0, false)
	read(fast, 0, false)
	pad(termWindow - 1)
	put("head", "present")
	read(slow, 1, false)
	pad(1)
	read(fast, 1, false)
	// A candidate changes its signature so it no longer covers the query.
	// Key membership must revoke the result, even if all later writes miss.
	put("candidate", "blue")
	pad(383)
	read(fast, 0, false)
	put("candidate", "red")
	pad(383)
	read(fast, 1, false)
}

func TestTermFenceSearchBudget(t *testing.T) {
	db := Engine{termChanges: new([termWindow]termChange)}
	f := &termFence{want: signature{1, 1}}
	prev := termPrefix{fence: f}
	for _, tc := range []struct{ keys, limit int }{
		{0, 512}, {1, 512}, {2, 512}, {255, 152}, {1 << 18, 64},
	} {
		f.keys = make([]uint64, tc.keys)
		for i := range f.keys {
			f.keys[i] = uint64(i + 1)
		}
		if !db.unchanged(&prev, termView{epoch: uint64(tc.limit)}) || db.unchanged(&prev, termView{epoch: uint64(tc.limit + 1)}) {
			t.Fatal(tc)
		}
	}
}

func BenchmarkFenceBurst(b *testing.B) {
	for _, n := range []int{2, 1 << 18} {
		b.Run(fmt.Sprintf("keys=%d", n), func(b *testing.B) {
			db := Engine{termChanges: new([termWindow]termChange)}
			f := &termFence{want: signature{1, 1}, keys: make([]uint64, n)}
			for i := range f.keys {
				f.keys[i] = uint64(2*i + 1)
			}
			for i := range db.termChanges {
				db.termChanges[i].key = uint64((i*1031)%n) * 2
			}
			prev := termPrefix{fence: f}
			for _, lag := range []uint64{64, 128, 384, 512} {
				b.Run(fmt.Sprintf("lag=%d", lag), func(b *testing.B) {
					view := termView{epoch: lag}
					var reuse bool
					b.ReportAllocs()
					for b.Loop() {
						db.mu.RLock()
						reuse = db.unchanged(&prev, view)
						db.mu.RUnlock()
					}
					if reuse {
						b.ReportMetric(1, "reused")
					} else {
						b.ReportMetric(0, "reused")
					}
				})
			}
		})
	}
}
