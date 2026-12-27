package storage

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Pause one reader during verification, after it has pinned its view. Other
// readers share the cursor but must be able to abandon the queue independently.
func cancelReaders(t testing.TB, n int, hold time.Duration) []time.Duration {
	t.Helper()
	var paused atomic.Bool
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	p := wordIndex()
	p.Terms = func(_, v []byte, emit func(string)) error {
		if paused.CompareAndSwap(true, false) {
			close(entered)
			<-release
		}
		emit(string(v))
		return nil
	}
	db := NewEngine(Options{Dir: t.TempDir(), Projection: p})
	defer db.Close()
	if err := db.Put([]byte("k"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	cursor := db.TrackTerms(p.Revision, "value")
	paused.Store(true)
	done := make(chan struct{})
	go func() {
		defer close(done)
		rows, _, err := cursor.Read(t.Context())
		if err != nil || len(rows) != 1 {
			t.Errorf("active read: %v %v", rows, err)
		}
	}()
	defer func() { unblock(); <-done }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("verification did not start")
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var ready, wg sync.WaitGroup
	ready.Add(n)
	end := make([]time.Time, n)
	for i := range n {
		wg.Go(func() {
			ready.Done()
			rows, stats, err := cursor.Read(ctx)
			end[i] = time.Now()
			if err != context.Canceled || len(rows) != 0 || stats != (ProbeStats{}) {
				t.Errorf("cancelled read: %v %v %v", rows, stats, err)
			}
		})
	}
	ready.Wait()
	timer := time.AfterFunc(hold, unblock)
	defer timer.Stop()
	start := time.Now()
	cancel()
	wg.Wait()
	delays := make([]time.Duration, n)
	for i := range end {
		delays[i] = end[i].Sub(start)
	}
	return delays
}

func TestCursorCancelWhileQueued(t *testing.T) {
	if delay := slices.Max(cancelReaders(t, 32, 3*time.Second)); delay >= 3*time.Second {
		t.Fatalf("cancel waited for the active read: %v", delay)
	}
}

func BenchmarkCursorCancel(b *testing.B) {
	for _, clients := range []int{1, 8, 32, 64} {
		b.Run(fmt.Sprintf("clients=%d", clients), func(b *testing.B) {
			var delays []time.Duration
			for range b.N {
				delays = append(delays, cancelReaders(b, clients, 100*time.Millisecond)...)
			}
			slices.Sort(delays)
			for _, p := range []int{50, 95, 99} {
				b.ReportMetric(float64(delays[(len(delays)*p+99)/100-1])/1e3, fmt.Sprintf("p%d-us", p))
			}
		})
	}
}

func BenchmarkCursorWarm(b *testing.B) {
	p := wordIndex()
	db := NewEngine(Options{Dir: b.TempDir(), Projection: p})
	defer db.Close()
	if err := db.Put([]byte("k"), []byte("value")); err != nil {
		b.Fatal(err)
	}
	cursor := db.TrackTerms(p.Revision, "value")
	ctx := b.Context()
	if _, _, err := cursor.Read(ctx); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if rows, stats, err := cursor.Read(ctx); err != nil || len(rows) != 1 || !stats.ReusedResult {
			b.Fatal(rows, stats, err)
		}
	}
}

func TestCursorSharesPublishedResult(t *testing.T) {
	p := wordIndex()
	db := NewEngine(Options{Dir: t.TempDir(), Projection: p})
	defer db.Close()
	cursor := db.TrackTerms(p.Revision, "profile")
	for generation := range 20 {
		value := fmt.Sprintf("profile %d", generation)
		if err := db.Put([]byte("k"), []byte(value)); err != nil {
			t.Fatal(err)
		}
		var scans atomic.Int32
		var readers sync.WaitGroup
		start := make(chan struct{})
		for range 32 {
			readers.Go(func() {
				<-start
				rows, stats, err := cursor.Read(t.Context())
				if err != nil || len(rows) != 1 || string(rows[0].Value) != value {
					t.Errorf("expected %q, got %v %v", value, rows, err)
					return
				}
				rows[0].Value[0] = 'X'
				if !stats.ReusedResult {
					scans.Add(1)
				}
			})
		}
		close(start)
		readers.Wait()
		if scans.Load() != 1 {
			t.Fatalf("generation %d scanned %d times", generation, scans.Load())
		}
	}
}
