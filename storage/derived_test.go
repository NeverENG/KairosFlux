package storage

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

type echoCollector struct{}

func (echoCollector) Observe(_, v []byte) []byte { return v }

func TestDerivedIndexAndRetirement(t *testing.T) {
	dir := t.TempDir()
	db := NewEngine(Options{Dir: dir, MaxCompactionSize: 2, NewCollector: func() Collector { return echoCollector{} }})
	defer db.Close()
	for i := 0; i < 4; i++ {
		for j := range 37 {
			k := []byte(fmt.Sprintf("%02d", j))
			v := []byte(fmt.Sprintf("%d-%d", i, j))
			if err := db.Put(k, v); err != nil {
				t.Fatal(err)
			}
		}
		if i == 3 {
			if err := db.Delete([]byte("01")); err != nil {
				t.Fatal(err)
			}
		}
		db.Flush()
		if i%2 == 1 {
			db.CompactSSTable(0)
		}
	}
	files, _ := filepath.Glob(filepath.Join(dir, "*.derived"))
	if len(files) != 1 || len(db.sst.LevelFiles(2)) != 1 {
		t.Fatal(files)
	}
	for i := range 4 {
		for j := range 37 {
			b := []byte(fmt.Sprintf("%d-%d", i, j))
			got, ok := db.Derived(sha256.Sum256(b))
			if ok != (i == 3 && j != 1) || ok && !bytes.Equal(got, b) {
				t.Fatalf("key %d version %d got %q", j, i, got)
			}
		}
	}
	f, err := os.OpenFile(files[0], os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte("x"), 0); err != nil {
		t.Fatal(err)
	}
	f.Close()
	if _, ok := db.Derived(sha256.Sum256([]byte("3-0"))); ok {
		t.Fatal("corrupted hit")
	}
	if b, err := db.Get([]byte("00")); err != nil || string(b) != "3-0" {
		t.Fatal(string(b), err)
	}
}
