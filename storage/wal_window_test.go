package storage

import (
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"
)

func TestWALCommitWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := &WAL{reqCh: make(chan *walReq, walMaxBatch), closeCh: make(chan struct{})}
		var window commitWindow
		defer window.stop()
		var prior []*walReq
		check := func(count int, elapsed time.Duration) {
			t.Helper()
			start := time.Now()
			prior = window.collect(w, prior, &walReq{})
			if len(prior) != count || time.Since(start) != elapsed {
				t.Fatalf("got %d requests in %v; want %d in %v", len(prior), time.Since(start), count, elapsed)
			}
		}
		// An isolated writer and a pair of writers must not pay timer latency.
		check(1, 0)
		w.reqCh <- &walReq{}
		check(2, 0)
		// A busy wave picks up late arrivals without restarting the deadline.
		for range 3 {
			w.reqCh <- &walReq{}
		}
		go func() {
			time.Sleep(100 * time.Microsecond)
			w.reqCh <- &walReq{}
		}()
		check(5, 150*time.Microsecond)
		check(1, 150*time.Microsecond)
		check(1, 0)
		// Only dense bursts get the longer grace. A quiet group resets it.
		for range 14 {
			w.reqCh <- &walReq{}
		}
		check(15, 150*time.Microsecond)
		for range 15 {
			w.reqCh <- &walReq{}
		}
		go func() {
			time.Sleep(300 * time.Microsecond)
			w.reqCh <- &walReq{}
		}()
		check(17, 350*time.Microsecond)
		check(1, 350*time.Microsecond)
		check(1, 0)
		for range walMaxBatch {
			w.reqCh <- &walReq{}
		}
		check(walMaxBatch, 0)
		// Close while waiting for the partially filled final group.
		go func() { time.Sleep(20 * time.Microsecond); close(w.closeCh) }()
		check(2, 20*time.Microsecond)
	})
}

func TestWALSyncCount(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	w, err := NewWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	a := WALRecord{WALOpPut, []byte("version"), []byte("one")}
	b := WALRecord{WALOpPut, []byte("head"), []byte("1")}
	if err := w.AppendPairAndApply(a, b, nil); err != nil {
		t.Fatal(err)
	}
	if err := w.Rewrite([]WALRecord{a, b}); err != nil {
		t.Fatal(err)
	}
	if w.SyncedBatches() != 1 {
		t.Fatal(w.SyncedBatches())
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	recovered, err := NewWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	if recovered.SyncedBatches() != 0 {
		t.Fatal("replayed syncs")
	}
}
