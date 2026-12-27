package storage

import (
	"fmt"
	"os"
	"reflect"
	"strconv"
	"testing"
)

func TestRangeRunLazyBuffers(t *testing.T) {
	opts := testOptions(t)
	opts.MaxCompactionSize = 2
	e := NewEngine(opts)
	defer e.Close()
	key := func(i int) string { return fmt.Sprintf("%05d", i) }
	for i := 0; i < 12; i++ {
		entries := make([]LogEntry, 128)
		for j := range entries {
			k := key(i*128 + j)
			entries[j] = entry(k, k)
		}
		if err := e.sst.WriteToSSTable(entries); err != nil {
			t.Fatal(err)
		}
	}
	sources, err := e.pinScan(nil, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, src := range sources {
		defer src.Close()
	}
	if len(sources) != 1 {
		t.Fatalf("%d independent sources", len(sources))
	}
	run := sources[0].(*rangeIterator)
	for _, table := range run.tables {
		if table.r != nil {
			t.Fatal("allocated a buffer before the first read")
		}
	}
	if !run.Next() || string(run.Key()) != key(0) {
		t.Fatal(run.Err())
	}
	first := run.tables[0].r
	// Later files have not served a row yet. Retiring their paths must not
	// change the snapshot or force a reopen.
	e.CompactSSTable(0)
	if len(e.sst.LevelFiles(1)) != 1 {
		t.Fatal("compaction failed")
	}
	run.skipBefore([]byte(key(10 * 128)))
	if !run.Next() || string(run.Key()) != key(10*128) || run.tables[10].r != first {
		t.Fatal("buffer not transferred", run.Err())
	}
	for j := 10*128 + 1; j < 12*128; j++ {
		if !run.Next() || string(run.Key()) != key(j) || string(run.Value()) != key(j) {
			t.Fatal(j, run.Err())
		}
	}
	if run.Next() || run.Err() != nil || run.tables[11].r != first {
		t.Fatal(run.Err())
	}
	for _, table := range run.tables[:11] {
		if table.r != nil {
			t.Fatal("extra buffer retained")
		}
	}
}

func TestRangeRunOverlappingBoundaries(t *testing.T) {
	e := NewEngine(testOptions(t))
	defer e.Close()
	for _, rows := range [][]LogEntry{
		{entry("a", "a"), entry("b", "b")},
		{entry("c", "c"), entry("d", "stale")},
		{tomb("d"), entry("f", "f")},
		{entry("h", "h"), entry("z", "z")},
		{entry("b", "new"), entry("g", "g")},
	} {
		if err := e.sst.WriteToSSTable(rows); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.Delete([]byte("h")); err != nil {
		t.Fatal(err)
	}
	var got []string
	err := e.ScanRangeSeek(nil, []byte("h"), func(k, v []byte) ([]byte, bool) {
		got = append(got, string(v))
		if string(k) == "b" {
			return []byte("d"), true
		}
		return nil, true
	})
	if err != nil || !reflect.DeepEqual(got, []string{"a", "new", "f", "g"}) {
		t.Fatal(got, err)
	}
}

func TestRangeRunLateFailure(t *testing.T) {
	e := NewEngine(testOptions(t))
	defer e.Close()
	paths := writeSSTables(t, e.sst, 3, 16)
	seen := 0
	err := e.ScanRangeChecked(nil, nil, func(k, v []byte) bool {
		seen++
		if seen == 1 {
			if err := os.Truncate(paths[1], 0); err != nil {
				t.Fatal(err)
			}
		}
		return true
	})
	if err == nil || seen > 16 {
		t.Fatalf("late I/O failure hidden, seen=%d err=%v", seen, err)
	}
}

// Compare interleaved ascending runs, reverse jumps and overlapping revisions
// against a flat latest-value model for both sequential and sparse readers.
func TestRangeRunModel(t *testing.T) {
	e := NewEngine(testOptions(t))
	defer e.Close()
	const n = 2048
	latest := make([]string, n)
	key := func(i int) string { return fmt.Sprintf("%05d", i) }
	for table := 0; table < 32; table++ {
		base := (table * 197) % n
		var rows []LogEntry
		for j := base; j < base+151 && j < n; j++ {
			v := fmt.Sprintf("%d/%d", table, j)
			if (table+j)%7 == 0 {
				latest[j] = ""
				rows = append(rows, tomb(key(j)))
			} else {
				latest[j] = v
				rows = append(rows, entry(key(j), v))
			}
		}
		if err := e.sst.WriteToSSTable(rows); err != nil {
			t.Fatal(err)
		}
	}
	for _, step := range []int{1, 7, 64, 173, 499} {
		start, end := step/2, n-1-step/3
		var want, got []string
		for i := start; i <= end; {
			if latest[i] == "" {
				i++
				continue
			}
			want = append(want, latest[i])
			i += step
		}
		err := e.ScanRangeSeek([]byte(key(start)), []byte(key(end)), func(k, v []byte) ([]byte, bool) {
			got = append(got, string(v))
			if step == 1 {
				return nil, true
			}
			i, err := strconv.Atoi(string(k))
			if err != nil {
				t.Fatal(err)
			}
			return []byte(key(i + step)), true
		})
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("step=%d got %d want %d, err=%v", step, len(got), len(want), err)
		}
	}
}
