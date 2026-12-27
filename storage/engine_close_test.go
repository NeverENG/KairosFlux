package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
)

func TestEngineClosePinnedScan(t *testing.T) {
	db := NewEngine(testOptions(t))
	for i := range 8 {
		if err := db.sst.WriteToSSTable([]LogEntry{entry(fmt.Sprint(i), "ok")}); err != nil {
			t.Fatal(err)
		}
	}
	seen := 0
	err := db.ScanRangeChecked(nil, nil, func(k, v []byte) bool {
		if seen == 0 {
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if string(k) != fmt.Sprint(seen) || string(v) != "ok" {
			t.Fatal(k, v)
		}
		seen++
		return true
	})
	if err != nil || seen != 8 || len(db.sst.fdCache) != 0 {
		t.Fatal(seen, err, len(db.sst.fdCache))
	}
	if _, err := db.sst.openRef(db.sst.Metas()[0].Filepath); !errors.Is(err, os.ErrClosed) {
		t.Fatal(err)
	}
}

func TestEngineCloseConcurrentPins(t *testing.T) {
	db := NewEngine(testOptions(t))
	if err := db.sst.WriteToSSTable([]LogEntry{entry("k", "ok")}); err != nil {
		t.Fatal(err)
	}
	path := db.sst.Metas()[0].Filepath
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 64 {
		wg.Go(func() {
			<-start
			f, err := db.sst.openRef(path)
			if errors.Is(err, os.ErrClosed) {
				return
			}
			if err != nil {
				t.Error(err)
				return
			}
			defer db.sst.closeRef(path)
			if _, err = f.ReadAt([]byte{0}, 0); err != nil {
				t.Error(err)
			}
		})
	}
	for range 8 {
		wg.Go(func() {
			<-start
			if err := db.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	close(start)
	wg.Wait()
	if len(db.sst.fdCache) != 0 {
		t.Fatal("late open after shutdown")
	}
}

func TestEngineCloseCancelledProbe(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var gate sync.Once
	var pause bool
	p := wordIndex()
	original := p.Terms
	p.Terms = func(k, v []byte, emit func(string)) error {
		if pause {
			gate.Do(func() { close(entered); <-release })
		}
		return original(k, v, emit)
	}
	db := NewEngine(Options{Dir: t.TempDir(), Projection: p})
	for i := range probeWindow {
		if err := db.sst.WriteToSSTable([]LogEntry{entry(fmt.Sprint(i), "hit")}); err != nil {
			t.Fatal(err)
		}
	}
	// Pause the first fallback projection after all main files are pinned.
	if err := os.Remove(db.sst.Metas()[0].Filepath + termSuffix); err != nil {
		t.Fatal(err)
	}
	pause = true
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cursor := db.TrackTerms(p.Revision, "hit")
	done := make(chan error, 1)
	go func() { _, _, err := cursor.Read(ctx); done <- err }()
	select {
	case <-entered:
	case err := <-done:
		t.Fatal("probe did not pause", err)
	}
	cancel()
	err := db.Close()
	close(release)
	if readErr := <-done; err != nil || readErr != context.Canceled {
		t.Fatal(err, readErr)
	}
	if len(db.sst.fdCache) != 0 || db.termPrefetch.Load() || cursor.prev.Load() != nil {
		t.Fatal("cancelled lookup leaked state")
	}
}
