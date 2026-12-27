package storage

import (
	"errors"
	"fmt"
	"os"
	"testing"
	"testing/synctest"
)

// Reserve the entire budget before the first write reaches the skip list.
// The first flush signal must therefore find an empty table.
func TestEnginePressure(t *testing.T) {
	for _, shutdown := range []bool{false, true} {
		t.Run(fmt.Sprintf("shutdown=%v", shutdown), func(t *testing.T) {
			dir := t.TempDir()
			synctest.Test(t, func(t *testing.T) {
				resume := make(chan struct{})
				p := wordIndex()
				project := p.Terms
				p.Terms = func(k, v []byte, emit func(string)) error {
					if string(k) == "a" {
						<-resume
					}
					return project(k, v, emit)
				}
				db := NewEngine(Options{Dir: dir, Projection: p, MaxInflightBytes: 2, MaxCompactionSize: 1000})
				defer db.Close()
				const writers = 64
				done := make(chan error, writers+1)
				go func() { done <- db.Put([]byte("a"), []byte("v")) }()
				synctest.Wait()
				if db.InflightBytes() != 2 {
					t.Fatal("missing reservation")
				}
				for i := range writers {
					go func() {
						k := fmt.Appendf(nil, "k%02d", i)
						if i%2 == 0 {
							done <- db.Delete(k)
						} else {
							done <- db.Put(k, []byte("w"))
						}
					}()
				}
				synctest.Wait()
				if len(done) != 0 {
					t.Fatal("budget bypassed")
				}
				if shutdown {
					if err := db.Close(); err != nil {
						t.Fatal(err)
					}
					synctest.Wait()
					if len(done) != writers {
						t.Errorf("shutdown released %d/%d waiters", len(done), writers)
					}
				}
				close(resume)
				synctest.Wait()
				if len(done) != writers+1 {
					t.Fatalf("completed %d/%d", len(done), writers+1)
				}
				for range writers + 1 {
					err := <-done
					if shutdown && !errors.Is(err, os.ErrClosed) || !shutdown && err != nil {
						t.Fatal(err)
					}
				}
				if shutdown {
					if db.InflightBytes() != 0 || db.active.size != 0 || db.termEpoch != 0 {
						t.Fatal("published after shutdown")
					}
					return
				}
				db.Flush()
				if db.InflightBytes() != 0 {
					t.Fatal("credit leak")
				}
				for i := range writers {
					v, err := db.Get(fmt.Appendf(nil, "k%02d", i))
					if i%2 == 0 && !errors.Is(err, ErrKeyNotFound) || i%2 != 0 && (err != nil || string(v) != "w") {
						t.Fatal(i, v, err)
					}
				}
			})
		})
	}
}

func TestEngineClosedWrites(t *testing.T) {
	db := NewEngine(testOptions(t))
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("a"), []byte("v")); !errors.Is(err, os.ErrClosed) {
		t.Fatal(err)
	}
	if err := db.Delete([]byte("a")); !errors.Is(err, os.ErrClosed) {
		t.Fatal(err)
	}
}

// A reservation may be granted before the worker takes flushMu.
// A stale pressure event must not consume an explicit flush request.
func TestExpiredPressure(t *testing.T) {
	db := NewEngine(Options{Dir: t.TempDir(), MaxInflightBytes: 8})
	defer db.Close()
	if err := db.Put([]byte("a"), []byte("b")); err != nil {
		t.Fatal(err)
	}
	db.flush(true)
	if db.InflightBytes() != 2 || len(db.sst.Metas()) != 0 {
		t.Fatal("flushed without a waiter")
	}
	db.Flush()
	if db.InflightBytes() != 0 || len(db.sst.Metas()) != 1 {
		t.Fatal("explicit flush suppressed")
	}
}
