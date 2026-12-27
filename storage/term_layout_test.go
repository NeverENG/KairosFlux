package storage

import (
	"reflect"
	"testing"
)

func TestTermLayout(t *testing.T) {
	p := wordIndex()
	db := NewEngine(Options{Dir: t.TempDir(), MaxCompactionSize: 2, Projection: p})
	defer db.Close()
	c := db.TrackTerms(p.Revision, "red")
	check := func(n int, reuse bool) ProbeStats {
		t.Helper()
		got, s, err := c.Read(t.Context())
		fresh, _, e := db.LookupTerms(t.Context(), p.Revision, "red")
		if err != nil || e != nil || s.ReusedResult != reuse || len(got) != n || len(fresh) != n || (n > 0 && !reflect.DeepEqual(got, fresh)) {
			t.Fatal(got, s, err, fresh, e)
		}
		return s
	}
	if err := db.Put([]byte("k"), []byte("red")); err != nil {
		t.Fatal(err)
	}
	db.Flush()
	check(1, false)
	if err := db.Put([]byte("x"), []byte("blue")); err != nil {
		t.Fatal(err)
	}
	db.Flush()
	check(1, true)
	db.CompactSSTable(0)
	check(1, true)
	if err := db.Delete([]byte("k")); err != nil {
		t.Fatal(err)
	}
	if s := check(0, false); s.ReusedTables != 0 {
		t.Fatal(s)
	}
	db.Flush()
	check(0, true)
	if err := db.FlushToSSTable([]LogEntry{{Key: []byte("z"), Value: []byte("red")}}); err != nil {
		t.Fatal(err)
	}
	check(1, false)
	metas := db.sst.Metas()
	db.sst.RemoveMeta(metas[len(metas)-1])
	check(0, false)
}

func TestTermLayoutExternalWriteDuringFlush(t *testing.T) {
	p := wordIndex()
	db := NewEngine(Options{Dir: t.TempDir(), Projection: p})
	defer db.Close()
	if err := db.Put([]byte("k"), []byte("red")); err != nil {
		t.Fatal(err)
	}
	// Stop at the boundary between publication and retirement.
	db.mu.Lock()
	dirty := db.active
	db.dirty = dirty
	db.active = newSkipList(32, .5)
	before := db.sst.untracked.Load()
	db.mu.Unlock()
	if err := db.sst.writeTable(collectAllEntry(dirty), dirty, false); err != nil {
		t.Fatal(err)
	}
	if err := db.sst.WriteToSSTable([]LogEntry{{Key: []byte("k"), Value: []byte("blue")}}); err != nil {
		t.Fatal(err)
	}
	c := db.TrackTerms(p.Revision, "red")
	if rows, _, err := c.Read(t.Context()); err != nil || len(rows) != 1 {
		t.Fatal(rows, err)
	}
	db.mu.Lock()
	db.retireDirty(before)
	db.mu.Unlock()
	db.credits.Release(dirty.byteSize)
	if rows, s, err := c.Read(t.Context()); err != nil || len(rows) != 0 || s.ReusedResult {
		t.Fatal(rows, s, err)
	}
}
