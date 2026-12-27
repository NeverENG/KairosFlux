package storage

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestMergeCannotResurrectConcurrentFlush(t *testing.T) {
	for _, next := range []string{"new", ""} {
		t.Run("overwrite="+next, func(t *testing.T) {
			var pause atomic.Bool
			entered, release := make(chan struct{}), make(chan struct{})
			p := wordIndex()
			p.Terms = func(_, v []byte, emit func(string)) error {
				if string(v) == "old" && pause.CompareAndSwap(true, false) {
					close(entered)
					<-release
				}
				emit(string(v))
				return nil
			}
			opts := Options{Dir: t.TempDir(), Projection: p, MaxCompactionSize: 2}
			db := NewEngine(opts)
			defer db.Close()
			write := func(k, s string) {
				var err error
				if s == "" {
					err = db.Delete([]byte(k))
				} else {
					err = db.Put([]byte(k), []byte(s))
				}
				if err != nil {
					t.Fatal(err)
				}
				db.Flush()
			}
			write("x", "old")
			write("y", "other")
			pause.Store(true)
			done := make(chan struct{})
			go func() { db.CompactSSTable(0); close(done) }()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				close(release)
				t.Fatal("merge did not start")
			}
			write("x", next)
			close(release)
			<-done
			check := func(e *Engine) {
				t.Helper()
				v, err := e.Get([]byte("x"))
				if string(v) != next || (next == "" && err != ErrKeyNotFound) || (next != "" && err != nil) {
					t.Fatalf("got %q %v want %q", v, err, next)
				}
				rows, _, err := e.LookupTerms(context.Background(), p.Revision, "old")
				if err != nil || len(rows) != 0 {
					t.Fatal(rows, err)
				}
			}
			check(db)
			restart := NewEngine(opts)
			defer restart.Close()
			check(restart)
		})
	}
}

func TestAutomaticProjectionCompaction(t *testing.T) {
	opts := Options{Dir: t.TempDir(), Projection: wordIndex(), MaxMemTableSize: 1, MaxCompactionSize: 2}
	db := NewEngine(opts)
	defer db.Close()
	wait := func(level int) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for len(db.sst.LevelFiles(level)) == 0 {
			if time.Now().After(deadline) {
				t.Fatalf("no L%d", level)
			}
			time.Sleep(time.Millisecond)
		}
	}
	for generation, word := range []string{"old", "fresh"} {
		for _, k := range []string{"x", "y"} {
			if err := db.Put([]byte(k), []byte(word)); err != nil {
				t.Fatal(err)
			}
		}
		wait(generation)
	}
	rows, stats, err := db.LookupTerms(context.Background(), "words/1", "fresh")
	if err != nil || len(rows) != 2 || stats.FallbackBlocks != 0 {
		t.Fatal(err, rows, stats)
	}
}
