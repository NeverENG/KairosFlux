package storage

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"strings"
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
