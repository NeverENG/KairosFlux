package storage

import (
	"bytes"
	"os"
	"testing"
)

func TestProjectionFollowsFlushAndMerge(t *testing.T) {
	calls := 0
	p := Projection{Revision: "test", Terms: func(_, v []byte, emit func(string)) error { calls++; emit(string(v)); return nil }}
	db := NewEngine(Options{Dir: t.TempDir(), Projection: p, MaxCompactionSize: 2})
	defer db.Close()
	put := func(s string) {
		if err := db.Put([]byte("k"), []byte(s)); err != nil {
			t.Fatal(err)
		}
	}
	put("old")
	put("new")
	db.Flush()
	if calls != 2 {
		t.Fatal("flush projected twice", calls)
	}
	name := db.sst.Metas()[0].Filepath + termSuffix
	before, err := os.ReadFile(name)
	if err != nil || len(before) != 128*12 {
		t.Fatal(err, len(before))
	}
	if err := db.Delete([]byte("k")); err != nil {
		t.Fatal(err)
	}
	db.Flush()
	db.CompactSSTable(0)
	if _, err := os.Stat(name); !os.IsNotExist(err) {
		t.Fatal(err)
	}
	after, err := os.ReadFile(db.sst.Metas()[0].Filepath + termSuffix)
	if err != nil || len(after) != len(before) || bytes.Equal(before, after) {
		t.Fatal(err)
	}
	for i := 0; i < len(after); i += 12 {
		if !bytes.Equal(after[i:i+8], make([]byte, 8)) {
			t.Fatal("tombstone carried terms")
		}
	}
}
