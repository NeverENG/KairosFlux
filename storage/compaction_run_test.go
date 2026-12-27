package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestCompactionRunBudget(t *testing.T) {
	opts := Options{Dir: t.TempDir(), MaxCompactionSize: 4, Projection: wordIndex()}
	ss := NewSSTable(opts)
	defer ss.closeFiles()
	e := newBareMemTable(ss, opts)
	for i := range 17 {
		if err := ss.WriteToSSTable([]LogEntry{entry("key", fmt.Sprint(i))}); err != nil {
			t.Fatal(err)
		}
	}
	initial := ss.Metas()
	for turn := 1; turn <= 4; turn++ {
		e.compact(0, true)
		left := ss.LevelFiles(0)
		if len(left) != 17-turn*4 || left[0] != initial[turn*4] {
			t.Fatal(turn, len(left))
		}
		if got, err := e.getFromSSTables([]byte("key")); err != nil || string(got) != "16" {
			t.Fatal(turn, got, err)
		}
	}
	if len(ss.LevelFiles(2)) != 1 || len(ss.Metas()) != 2 {
		t.Fatal("no cascade")
	}
	reopened := NewEngine(opts)
	defer reopened.Close()
	rows, _, err := reopened.LookupTerms(t.Context(), opts.Projection.Revision, "16")
	if err != nil || len(rows) != 1 || string(rows[0].Value) != "16" {
		t.Fatal(rows, err)
	}
}

// A restored directory can contain mixed levels. Skipping over the L1
// deletion to merge an older L0 and a newer unrelated L0 resurrects "a".
func TestCompactionRunRespectsTombstone(t *testing.T) {
	opts := Options{Dir: t.TempDir(), MaxCompactionSize: 2}
	ss := NewSSTable(opts)
	defer ss.closeFiles()
	for _, row := range []LogEntry{entry("a", "old"), {Key: []byte("a")}, entry("b", "new")} {
		if err := ss.WriteToSSTable([]LogEntry{row}); err != nil {
			t.Fatal(err)
		}
	}
	path := ss.Metas()[1].Filepath
	renamed := filepath.Join(opts.Dir, fmt.Sprintf("sstable_merged_L1_1_%d.sst", parseCreateTsFromName(filepath.Base(path))))
	if err := os.Rename(path, renamed); err != nil {
		t.Fatal(err)
	}
	e := NewEngine(opts)
	defer e.Close()
	e.CompactSSTable(0)
	if _, err := e.Get([]byte("a")); !errors.Is(err, ErrKeyNotFound) {
		t.Fatal("resurrected after explicit compaction", err)
	}
	if err := e.sst.WriteToSSTable([]LogEntry{entry("c", "new")}); err != nil {
		t.Fatal(err)
	}
	e.compact(0, true)
	if len(e.sst.Metas()) != 2 {
		t.Fatal("did not merge eligible trailing run")
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := NewEngine(opts)
	defer reopened.Close()
	if _, err := reopened.Get([]byte("a")); !errors.Is(err, ErrKeyNotFound) {
		t.Fatal("resurrected after reopen", err)
	}
	for _, key := range []string{"b", "c"} {
		if v, err := reopened.Get([]byte(key)); err != nil || string(v) != "new" {
			t.Fatal(key, v, err)
		}
	}
}

func TestBackgroundRunMakesProgress(t *testing.T) {
	tables := []*SSTableMeta{{Level: 0}, {Level: 0}, {Level: 0}}
	if len(compactionRun(tables[:1], 0, 1, true)) != 0 || len(compactionRun(tables, 0, 1, true)) != 2 || len(compactionRun(tables, 0, 1, false)) != 3 {
		t.Fatal("invalid fan-in")
	}
}
