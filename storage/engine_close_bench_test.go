package storage

import (
	"errors"
	"fmt"
	"os"
	"runtime"
	"slices"
	"testing"
	"time"
)

// Keep every closed engine reachable, as in an Agent registry retaining
// completed workspaces. Count only descriptors owned by these engines.
func BenchmarkCloseProfileStores(b *testing.B) {
	const tables = 128
	opts := Options{Dir: b.TempDir(), Projection: wordIndex()}
	src := NewSSTable(opts)
	for i := range tables {
		k := fmt.Sprintf("id%06d", i)
		if err := src.WriteToSSTable([]LogEntry{entry(k, "profile")}); err != nil {
			b.Fatal(err)
		}
	}
	var retained []*Engine
	var costs []time.Duration
	idle, held := 0, 0
	b.ResetTimer()
	for range b.N {
		db := NewEngine(opts)
		retained = append(retained, db)
		got, _, err := db.LookupTerms(b.Context(), opts.Projection.Revision, "profile")
		if err != nil || len(got) != tables {
			b.Fatal(len(got), err)
		}
		path := db.sst.Metas()[0].Filepath
		pin, err := db.sst.openRef(path)
		if err != nil {
			b.Fatal(err)
		}
		fds := make([]*os.File, 0, tables)
		for _, e := range db.sst.fdCache {
			if e.f != pin {
				fds = append(fds, e.f)
			}
		}
		if len(fds) != tables-1 {
			b.Fatal("unexpected cache size", len(fds))
		}
		start := time.Now()
		if err := db.Close(); err != nil {
			b.Fatal(err)
		}
		costs = append(costs, time.Since(start))
		for _, f := range fds {
			if _, err := f.Stat(); err == nil {
				idle++
			} else if !errors.Is(err, os.ErrClosed) {
				b.Fatal(err)
			}
		}
		if _, err := pin.ReadAt([]byte{0}, 0); err != nil {
			b.Fatal(err)
		}
		db.sst.closeRef(path)
		if _, err := pin.Stat(); err == nil {
			held++
		} else if !errors.Is(err, os.ErrClosed) {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	slices.Sort(costs)
	for _, p := range []int{50, 95, 99} {
		b.ReportMetric(float64(costs[(p*len(costs)-1)/100])/1e3, fmt.Sprintf("close-p%d-us", p))
	}
	b.ReportMetric(float64(idle), "idle-still-open")
	b.ReportMetric(float64(held), "released-still-open")
	runtime.KeepAlive(retained)
	for _, db := range retained {
		for _, meta := range db.sst.Metas() {
			db.sst.closeFile(meta.Filepath)
		}
	}
}
