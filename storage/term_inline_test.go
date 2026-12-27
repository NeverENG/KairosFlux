package storage

import (
	"errors"
	"fmt"
	"os"
	"testing"
)

func TestInlineTermStripe(t *testing.T) {
	for _, n := range []int{1, 63, 64, 65, 4096, 4097} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			opts := Options{Dir: t.TempDir(), Projection: wordIndex(), MaxCompactionSize: 2}
			db := NewEngine(opts)
			defer func() { db.Close() }()
			entries := make([]LogEntry, n)
			for i := range entries {
				entries[i] = entry(fmt.Sprintf("k%04d", i), "blue")
			}
			last := entries[n-1].Key
			entries[n-1].Value = []byte("red")
			if err := db.sst.writeTable(entries, nil, true); err != nil {
				t.Fatal(err)
			}
			path := db.sst.Metas()[0].Filepath
			offset := db.sst.getBlockIndex(path).termOffset
			_, err := os.Stat(path + termSuffix)
			inline := n <= 4096
			if (offset > 0) != inline || (inline && !os.IsNotExist(err)) || (!inline && err != nil) {
				t.Fatal(offset, err)
			}
			check := func(hits, fallback int) {
				t.Helper()
				got, st, err := db.LookupTerms(t.Context(), opts.Projection.Revision, "red")
				if err != nil || len(got) != hits || (hits > 0 && string(got[0].Key) != string(last)) || st.FallbackBlocks != fallback {
					t.Fatal(len(got), st, err)
				}
			}
			check(1, 0)
			reopen := func() {
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				db = NewEngine(opts)
				if value, err := db.Get(last); err != nil || string(value) != "red" {
					t.Fatal(value, err)
				}
			}
			reopen()
			if db.sst.getBlockIndex(path).termOffset != offset {
				t.Fatal("offset changed after reopen")
			}
			check(1, 0)
			if !inline {
				return
			}
			opts.Projection.Revision = "new-revision"
			reopen()
			blocks := (n + SSTableBlockSize - 1) / SSTableBlockSize
			check(1, blocks)
			opts.Projection = wordIndex()
			// Corrupt only the inline payload. The primary rows and Bloom must
			// still be readable, and no damaged miss may suppress a real match.
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			f, err := os.OpenFile(path, os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			_, err = f.WriteAt(make([]byte, 128*(8*blocks+4)), offset)
			if closeErr := f.Close(); err != nil || closeErr != nil {
				t.Fatal(err, closeErr)
			}
			db = NewEngine(opts)
			check(1, blocks)
			if err := db.Delete(last); err != nil {
				t.Fatal(err)
			}
			db.Flush()
			db.CompactSSTable(0)
			check(0, 0)
			if len(db.sst.Metas()) != 1 {
				t.Fatal("merge failed")
			}
			if _, err := db.Get(last); !errors.Is(err, ErrKeyNotFound) {
				t.Fatal(err)
			}
		})
	}
}

func TestInlineTermWriteFailure(t *testing.T) {
	ss := NewSSTable(Options{Projection: wordIndex()})
	terms := ss.l0Terms("table.sst", 1, true)
	terms.observe([]byte("k"), []byte("red"), nil)
	for _, limit := range []int{0, 2, 4, 1200} {
		dst := &failingWriter{limit: limit}
		if err := terms.writeInline(dst, 0); !errors.Is(err, errDiskFull) {
			t.Fatal(limit, err)
		}
	}
}

// Force actual backpressure rather than requesting an inline writer directly.
// The explicit final flush is a sidecar. A single read spans both formats.
func TestInlineTermPressure(t *testing.T) {
	opts := Options{Dir: t.TempDir(), Projection: wordIndex(), MaxInflightBytes: 1, MaxCompactionSize: 1000}
	db := NewEngine(opts)
	defer func() { db.Close() }()
	n := probeWindow + 2
	for i := range n {
		if err := db.Put(fmt.Appendf(nil, "k%03d", i), []byte("east")); err != nil {
			t.Fatal(err)
		}
	}
	db.Flush()
	metas := db.sst.Metas()
	if len(metas) != n {
		t.Fatal(len(metas))
	}
	inline := 0
	for _, m := range metas {
		if db.sst.getBlockIndex(m.Filepath).termOffset > 0 {
			inline++
		}
	}
	if inline != n-1 {
		t.Fatal(inline)
	}
	check := func() {
		t.Helper()
		for _, serial := range []bool{true, false} {
			db.termPrefetch.Store(serial)
			rows, stats, err := db.LookupTerms(t.Context(), opts.Projection.Revision, "east")
			db.termPrefetch.Store(false)
			if err != nil || len(rows) != n || stats.FallbackBlocks != 0 {
				t.Fatal(len(rows), stats, err)
			}
			for i, r := range rows {
				if string(r.Key) != fmt.Sprintf("k%03d", i) {
					t.Fatal(i, r)
				}
			}
		}
	}
	check()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = NewEngine(opts)
	check()
}
