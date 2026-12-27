package storage

import (
	"errors"
	"os"
	"strings"
	"testing"
)

// A read failure on a newer candidate is not proof that it lacks the key.
func TestPointReadStopsAtUnreadableTable(t *testing.T) {
	for _, fault := range []string{"missing", "short", "bad-key", "bad-value", "legacy-short", "legacy-empty", "legacy-missing"} {
		t.Run(fault, func(t *testing.T) {
			e := NewEngine(testOptions(t))
			defer e.Close()
			key := []byte("k")
			for _, v := range []string{"stale", "latest"} {
				if err := e.sst.WriteToSSTable([]LogEntry{{Key: key, Value: []byte(v)}}); err != nil {
					t.Fatal(err)
				}
			}
			path := e.sst.Metas()[1].Filepath
			if strings.HasPrefix(fault, "legacy-") {
				e.sst.idxMu.Lock()
				e.sst.indexCache[path] = nil
				e.sst.idxMu.Unlock()
			}
			var err error
			switch fault {
			case "missing", "legacy-missing":
				err = os.Remove(path)
			case "legacy-empty":
				err = os.Truncate(path, 0)
			case "short", "legacy-short":
				err = os.Truncate(path, 6)
			case "bad-key", "bad-value":
				f, openErr := os.OpenFile(path, os.O_WRONLY, 0)
				if openErr != nil {
					t.Fatal(openErr)
				}
				off := int64(0)
				if fault == "bad-value" {
					off = 5
				}
				_, err = f.WriteAt([]byte{0, 0, 1, 0}, off)
				f.Close()
			}
			if err != nil {
				t.Fatal(err)
			}
			if got, err := e.Get(key); err == nil || errors.Is(err, ErrKeyNotFound) || got != nil {
				t.Fatalf("returned %q, %v", got, err)
			}
			if _, err := e.Get([]byte("a")); !errors.Is(err, ErrKeyNotFound) {
				t.Fatalf("disjoint key: %v", err)
			}
		})
	}
}
