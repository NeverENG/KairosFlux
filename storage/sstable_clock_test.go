package storage

import (
	"testing"
	"testing/synctest"
	"time"
)

// Both bubbles start at the same instant. The first advances its clock,
// so the second simulates restart after a clock rollback.
func TestTableClockRollback(t *testing.T) {
	opts := Options{Dir: t.TempDir(), Projection: wordIndex()}
	synctest.Test(t, func(t *testing.T) {
		db := NewEngine(opts)
		defer db.Close()
		time.Sleep(time.Hour)
		for _, v := range []string{"old", "middle"} {
			if err := db.sst.WriteToSSTable([]LogEntry{entry("k", v)}); err != nil {
				t.Fatal(err)
			}
		}
		if db.sst.Metas()[0].Filepath == db.sst.Metas()[1].Filepath {
			t.Fatal("same tick overwrote a table")
		}
	})
	synctest.Test(t, func(t *testing.T) {
		db := NewEngine(opts)
		defer db.Close()
		if err := db.sst.WriteToSSTable([]LogEntry{entry("k", "new")}); err != nil {
			t.Fatal(err)
		}
	})
	db := NewEngine(opts)
	defer db.Close()
	if n := len(db.sst.Metas()); n != 3 {
		t.Errorf("reopened %d tables, want 3", n)
	}
	if v, err := db.Get([]byte("k")); err != nil || string(v) != "new" {
		t.Fatalf("reopened value=%q err=%v", v, err)
	}
	for _, term := range []string{"old", "middle", "new"} {
		rows, _, err := db.LookupTerms(t.Context(), opts.Projection.Revision, term)
		if err != nil || len(rows) > 1 || (len(rows) == 1) != (term == "new") {
			t.Fatal(term, rows, err)
		}
	}
}
