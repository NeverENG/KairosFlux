package storage

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"runtime"
	"sync"
	"testing"
)

// Cross both stripe and window boundaries. Fallback must project every
// affected row even when a slot previously held valid masks.
func TestTermPrefetchOrder(t *testing.T) {
	p := wordIndex()
	db := NewEngine(Options{Dir: t.TempDir(), Projection: p})
	defer db.Close()
	for i := range 2*probeWindow + 1 {
		rows := []LogEntry{entry(fmt.Sprintf("x%03d", i), "red")}
		if i == 0 {
			rows = []LogEntry{entry("a", "red"), entry("b", "red")}
			for j := range stripeBlocks * SSTableBlockSize {
				rows = append(rows, entry(fmt.Sprintf("c%05d", j), "blue"))
			}
			rows = append(rows, entry("d", "red"))
		}
		if i == probeWindow {
			rows = []LogEntry{entry("a", "blue")}
		}
		if i == 2*probeWindow {
			rows = []LogEntry{{Key: []byte("b")}}
		}
		if err := db.sst.WriteToSSTable(rows); err != nil {
			t.Fatal(err)
		}
	}
	metas := db.sst.Metas()
	if err := os.Remove(metas[probeWindow+1].Filepath + termSuffix); err != nil {
		t.Fatal(err)
	}
	path := metas[0].Filepath + termSuffix
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	clear(data[128*(stripeBlocks*8+4):])
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	// Simulate other readers using the extra workers.
	db.termPrefetch.Store(true)
	serial, stats, err := db.LookupTerms(t.Context(), p.Revision, "red")
	db.termPrefetch.Store(false)
	if err != nil || stats.FallbackBlocks != 2 || len(serial) != 2*probeWindow-1 || string(serial[0].Key) != "d" {
		t.Fatal(len(serial), stats, err)
	}
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			got, s, err := db.LookupTerms(t.Context(), p.Revision, "red")
			if err != nil || !reflect.DeepEqual(got, serial) || stats != s {
				t.Errorf("serial mismatch: %d %+v %v", len(got), s, err)
			}
		})
	}
	wg.Wait()
	if db.termPrefetch.Load() {
		t.Fatal("prefetch lease retained")
	}
}

func TestTermPrefetchCancel(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 2 {
		t.Skip("single worker")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var reading bool
	p := wordIndex()
	p.Terms = func(_, v []byte, emit func(string)) error {
		if reading {
			cancel()
		}
		emit(string(v))
		return nil
	}
	db := NewEngine(Options{Dir: t.TempDir(), Projection: p})
	defer db.Close()
	for i := range probeWindow + 1 {
		if err := db.sst.WriteToSSTable([]LogEntry{entry(fmt.Sprint(i), "x")}); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Remove(db.sst.Metas()[0].Filepath + termSuffix); err != nil {
		t.Fatal(err)
	}
	c := db.TrackTerms(p.Revision, "x")
	reading = true
	rows, _, err := c.Read(ctx)
	if err != context.Canceled || rows != nil || db.termPrefetch.Load() || c.prev.Load() != nil {
		t.Fatal("published cancelled read", err)
	}
	db.sst.fdMu.RLock()
	for _, e := range db.sst.fdCache {
		if e.refs != 0 {
			t.Errorf("pinned after cancellation: %d", e.refs)
		}
	}
	db.sst.fdMu.RUnlock()
	reading = false
	rows, s, err := c.Read(t.Context())
	if err != nil || len(rows) != probeWindow+1 || s.ReusedResult || s.FallbackBlocks != 1 {
		t.Fatal(len(rows), s, err)
	}
}

func TestTermPrefetchOversize(t *testing.T) {
	plan := tableMatches{stripes: make([]stripeMatch, 1), bytes: 42, fallback: 1}
	large := termTable{index: &blockIndex{entries: make([]BlockIndexEntry, maxPlannedStripes*stripeBlocks+1)}}
	plan.read(t.Context(), large, "rev", signature{}, nil)
	if len(plan.stripes) != 0 || plan.bytes != 0 || plan.fallback != 0 {
		t.Fatal("reused stale stripe")
	}
}
