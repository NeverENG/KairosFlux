package storage

import (
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func TestCompactionRejectsIncompleteInput(t *testing.T) {
	for _, fault := range []string{"row-boundary", "short-header", "early-footer", "overrun", "late-error"} {
		t.Run(fault, func(t *testing.T) {
			opts := testOptions(t)
			opts.MaxCompactionSize = 2
			e := NewEngine(opts)
			defer e.Close()
			for _, rows := range [][]LogEntry{
				{entry("a", strings.Repeat("x", 8192)), entry("z", "stale")},
				{entry("b", "1"), entry("m", "2"), tomb("z")},
			} {
				if err := e.sst.WriteToSSTable(rows); err != nil {
					t.Fatal(err)
				}
			}
			inputs := e.sst.Metas()
			path := inputs[1].Filepath
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			damaged := append([]byte(nil), data...)
			switch fault {
			case "row-boundary":
				damaged = damaged[:10]
			case "short-header":
				damaged = damaged[:12]
			case "early-footer":
				binary.BigEndian.PutUint64(damaged[len(data)-12:], 10)
			case "overrun":
				binary.BigEndian.PutUint32(damaged[25:], 1)
			case "late-error":
				binary.BigEndian.PutUint32(damaged[25:], 8192)
			}
			if err := os.WriteFile(path, damaged, 0600); err != nil {
				t.Fatal(err)
			}
			e.CompactSSTable(0)
			if len(e.sst.LevelFiles(0)) != 2 || len(e.sst.LevelFiles(1)) != 0 {
				t.Fatal("published incomplete merge")
			}
			files, err := os.ReadDir(opts.Dir)
			if err != nil || len(files) != 2 {
				t.Fatalf("unpublished files left on disk: %v %v", files, err)
			}
			for _, src := range inputs {
				if _, err := os.Stat(src.Filepath); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.WriteFile(path, data, 0600); err != nil {
				t.Fatal(err)
			}
			e.CompactSSTable(0)
			filesOnDisk, err := filepath.Glob(filepath.Join(opts.Dir, "*.sst"))
			if err != nil || len(filesOnDisk) != 1 || len(e.sst.LevelFiles(1)) != 1 {
				t.Fatal(filesOnDisk, err)
			}
			fresh := NewSSTable(opts)
			defer fresh.closeFile(filesOnDisk[0])
			fresh.LoadSSTableMetaList()
			if len(fresh.Metas()) != 1 {
				t.Fatal("unexpected recovered tables")
			}
			for k, want := range map[string]string{"b": "1", "m": "2", "z": ""} {
				v, ok := fresh.ReadFromSSTable(filesOnDisk[0], []byte(k))
				if !ok || string(v) != want || (k == "z" && v != nil) {
					t.Fatalf("%s: %q %v", k, v, ok)
				}
			}
		})
	}
}

func TestPendingTableInvisibleOnRestart(t *testing.T) {
	opts := testOptions(t)
	path := filepath.Join(opts.Dir, "sstable_L0_123.sst")
	file, err := createPending(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.abort()
	// A complete first row makes a partial file look like a readable legacy SST.
	if _, err := file.Write([]byte{0, 0, 0, 1, 'k', 0, 0, 0, 1, 'v'}); err != nil {
		t.Fatal(err)
	}
	fresh := NewSSTable(opts)
	fresh.LoadSSTableMetaList()
	if len(fresh.Metas()) != 0 {
		t.Fatal("recovered unfinished table")
	}
}

func TestScanRejectsUnreadableShadow(t *testing.T) {
	e := NewEngine(testOptions(t))
	defer e.Close()
	for _, rows := range [][]LogEntry{{entry("k", "stale")}, {tomb("k")}} {
		if err := e.sst.WriteToSSTable(rows); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Truncate(e.sst.Metas()[1].Filepath, 0); err != nil {
		t.Fatal(err)
	}
	visit := func(k, v []byte) bool { t.Errorf("resurrected %s=%s", k, v); return true }
	e.ScanRange(nil, nil, visit)
	if err := e.ScanRangeChecked(nil, nil, visit); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	e.sst.fdMu.RLock()
	defer e.sst.fdMu.RUnlock()
	for path, f := range e.sst.fdCache {
		if atomic.LoadInt32(&f.refs) != 0 {
			t.Errorf("ref leak: %s", path)
		}
	}
}

func TestCheckedScanReleasesLocksAndReportsLateFailure(t *testing.T) {
	opts := testOptions(t)
	opts.MaxCompactionSize = 2
	e := NewEngine(opts)
	defer e.Close()
	for _, rows := range [][]LogEntry{{entry("a", "1"), entry("b", "2"), entry("c", "3")}, {entry("b", "updated")}} {
		if err := e.sst.WriteToSSTable(rows); err != nil {
			t.Fatal(err)
		}
	}
	var got []string
	err := e.ScanRangeChecked(nil, nil, func(k, v []byte) bool {
		if len(got) == 0 {
			e.CompactSSTable(0)
		}
		got = append(got, string(v))
		return true
	})
	if err != nil || strings.Join(got, ",") != "1,updated,3" {
		t.Fatal(got, err)
	}
	// Truncate the last value logically while keeping file size and footer intact.
	path := e.sst.Metas()[0].Filepath
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.WriteAt([]byte{0, 0, 1, 0}, 10+16+5)
	f.Close()
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	err = e.ScanRangeChecked(nil, nil, func(k, v []byte) bool { count++; return true })
	if count == 0 || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(count, err)
	}
}
