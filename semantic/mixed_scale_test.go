package semantic

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	kf "github.com/ChronoBrew/KairosFlux"
	"github.com/ChronoBrew/KairosFlux/storage"
)

// The compactor serializes merges. An odd epoch denotes an active merge,
// and any change between two samples also proves interval overlap.
type mergeClock struct {
	slog.Handler
	epoch atomic.Uint64
}

func (m *mergeClock) Handle(ctx context.Context, r slog.Record) error {
	switch r.Message {
	case "compacting level", "level compaction completed":
		m.epoch.Add(1)
	}
	return m.Handler.Handle(ctx, r)
}

type readSample struct {
	elapsed time.Duration
	merging bool
}

func TestMixedExecution(t *testing.T) {
	dir := os.Getenv("KF_EXECUTION_DIR")
	if dir == "" {
		t.Skip("set KF_EXECUTION_DIR")
	}
	n, err := strconv.Atoi(os.Getenv("KF_SCALE_TERMS"))
	if err != nil || n < 1000 {
		t.Fatal("invalid scale")
	}
	id, err := os.ReadFile(filepath.Join(dir, "root"))
	if err != nil {
		t.Fatal(err)
	}
	round, _ := strconv.Atoi(os.Getenv("KF_EXECUTION_ROUND"))
	opts := kf.Options{DataDir: freshTree(t, dir), MemTableMaxInflightBytes: 16 << 20}
	old := slog.Default()
	clock := &mergeClock{Handler: slog.NewTextHandler(os.Stderr, nil)}
	slog.SetDefault(slog.New(clock))
	defer slog.SetDefault(old)
	db, err := kf.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if db != nil {
			db.Close()
		}
	}()
	e := Endpoint{Family: Family{Source: "signals", Template: "*"}, Path: "value"}
	probe, stats := agentProbe(db, string(id), e, "batch")
	const readers, writers, writes, width, queries = 32, 8, 16384, 32, 32768
	terms := make([]string, width*queries)
	expected := make([]int, len(terms))
	rng := rand.New(rand.NewPCG(231, uint64(round)))
	for i := range terms {
		v := rng.IntN(n)
		if i/width%2 == 0 && i%width < width/2 {
			v = i % width
		}
		terms[i], expected[i] = strconv.Itoa(v), 1+v%7
	}
	// Fixed writer work. Keep readers active until the final write returns.
	start, stop := make(chan struct{}), make(chan struct{})
	var ready, read, write sync.WaitGroup
	ready.Add(readers + writers)
	var samples [readers][]readSample
	var cursor atomic.Uint64
	for r := range readers {
		read.Go(func() {
			ready.Done()
			<-start
			for {
				select {
				case <-stop:
					return
				default:
				}
				l := int((cursor.Add(1)-1)%queries) * width
				epoch := clock.epoch.Load()
				at := time.Now()
				got, err := probe(t.Context(), terms[l:l+width])
				elapsed := time.Since(at)
				overlap := epoch%2 == 1 || epoch != clock.epoch.Load()
				if err != nil || !slices.Equal(got, expected[l:l+width]) {
					t.Errorf("read %d: %v got %v", l, err, got)
					return
				}
				select {
				case <-stop:
					return
				default:
				}
				samples[r] = append(samples[r], readSample{elapsed, overlap})
			}
		})
	}
	key := func(i int) string { return fmt.Sprintf("mixed/%08d", i) }
	value := func(i int) []byte { buf := make([]byte, 1024); binary.BigEndian.PutUint64(buf, uint64(i)); return buf }
	delays := make([]time.Duration, writes)
	for w := range writers {
		write.Go(func() {
			ready.Done()
			<-start
			for i := w; i < writes; i += writers {
				k, v := key(i), value(i)
				at := time.Now()
				seq, ok, err := db.PutVersionedIf(k, 0, v, int64(i+1), "mixed", 1)
				delays[i] = time.Since(at)
				if err != nil || !ok || seq != 1 {
					t.Errorf("write %d failed seq=%d %t %v", i, seq, ok, err)
					return
				}
			}
		})
	}
	ready.Wait()
	initial := clock.epoch.Load()
	before := storage.ReadCompactionStats()
	at := time.Now()
	close(start)
	write.Wait()
	close(stop)
	elapsed := time.Since(at)
	merged := clock.epoch.Load()/2 - initial/2
	after := storage.ReadCompactionStats()
	read.Wait()
	var all, during []time.Duration
	for _, stream := range samples {
		if len(stream) == 0 {
			t.Fatal("inactive reader")
		}
		for _, v := range stream {
			all = append(all, v.elapsed)
			if v.merging {
				during = append(during, v.elapsed)
			}
		}
	}
	if merged == 0 || len(during) == 0 || after.CompactionBytes <= before.CompactionBytes {
		t.Fatal("missing overlap", merged, len(during))
	}
	p99 := func(v []time.Duration) time.Duration { slices.Sort(v); return v[len(v)*99/100] }
	t.Logf("mixed agents=%d writers=%d writes=%d duration=%s completed=%d merges=%d flushBytes=%d mergeBytes=%d overlap=%d write/s=%.0f writeP99=%s requests/s=%.0f p99=%s overlapP99=%s %s", readers, writers, writes, elapsed, len(all), merged, after.FlushBytes-before.FlushBytes, after.CompactionBytes-before.CompactionBytes, len(during), writes/elapsed.Seconds(), p99(delays), float64(len(all))/elapsed.Seconds(), p99(all), p99(during), stats())
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = kf.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	for i := range writes {
		v, ok, err := db.CurrentVersion(key(i))
		if err != nil || !ok || v.Seq != 1 || !bytes.Equal(v.Payload, value(i)) {
			t.Fatalf("reopen %d: %v", i, err)
		}
	}
}
