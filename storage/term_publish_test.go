package storage

import (
	"os"
	"path/filepath"
	"testing"
)

// Closing a descriptor before a barrier makes the failure deterministic.
// A failed optional index may never veto a complete main file. The inverse
// must leave neither an orphaned index nor a cached block directory.
func TestTablePublicationBarriers(t *testing.T) {
	for _, fault := range []string{"none", "main-sync", "main-rename", "index-write", "index-sync", "index-rename"} {
		t.Run(fault, func(t *testing.T) {
			dir := t.TempDir()
			ss := NewSSTable(Options{Dir: dir, Projection: wordIndex()})
			path := filepath.Join(dir, "test.sst")
			f, err := createPending(path)
			if err != nil {
				t.Fatal(err)
			}
			defer f.abort()
			w := ss.newTerms(path)
			if w == nil {
				t.Fatal("no sidecar")
			}
			defer w.abort()
			pending, indexTemp := f.Name(), w.f.Name()
			if _, err := f.WriteString("data"); err != nil {
				t.Fatal(err)
			}
			w.observe([]byte("k"), []byte("east"), nil)
			switch fault {
			case "main-sync":
				err = f.Close()
			case "main-rename":
				err = os.Mkdir(path, 0700)
			case "index-sync":
				w.flush()
				if w.f == nil {
					t.Fatal("initial index write failed")
				}
				err = w.f.Close()
			case "index-write":
				err = w.f.Close()
			case "index-rename":
				err = os.Mkdir(w.path, 0700)
			}
			if err != nil {
				t.Fatal(err)
			}
			size, err := ss.publishTable(f, w, 4, nil, nil)
			wantMain := fault != "main-sync" && fault != "main-rename"
			if (err == nil) != wantMain || f.published != wantMain || (ss.indexCache[path] != nil) != wantMain || (ss.cachedBloom(path) != nil) != wantMain {
				t.Fatal(size, err, f.published)
			}
			if wantMain && size != 4 {
				t.Fatal(size)
			}
			// Exercise the same deferred cleanup used by flush and merge, then
			// check both temporary paths after the sync worker has returned.
			w.abort()
			f.abort()
			for _, name := range []string{pending, indexTemp} {
				if _, err := os.Stat(name); !os.IsNotExist(err) {
					t.Fatal(name, err)
				}
			}
			for name, want := range map[string]bool{path: wantMain, path + termSuffix: fault == "none"} {
				info, err := os.Stat(name)
				if err != nil && !os.IsNotExist(err) {
					t.Fatal(err)
				}
				if (err == nil && info.Mode().IsRegular()) != want {
					t.Fatal(name, info, err)
				}
			}
		})
	}
}
