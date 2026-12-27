package service

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/ChronoBrew/KairosFlux/config"
)

func TestTemporalStoreUnreadableLatestTable(t *testing.T) {
	kv := setupTemporalTest(t)
	ts := NewTemporalStore(kv)
	const key = "profile/37"
	for _, body := range []string{"old", "latest"} {
		if _, err := ts.PutVersioned(key, []byte(body), 1, "fixture", 1); err != nil {
			t.Fatal(err)
		}
		kv.storage.Flush()
	}
	files, err := filepath.Glob(filepath.Join(config.G.SSTablePath, "*.sst"))
	if err != nil || len(files) != 2 {
		t.Fatal(files, err)
	}
	newest := files[1]
	if err := os.Rename(newest, newest+".offline"); err != nil {
		t.Fatal(err)
	}
	if v, err := kv.Get([]byte(key)); !errors.Is(err, os.ErrNotExist) || v != nil {
		t.Errorf("transparent read %q %v", v, err)
	}
	if v, ok, err := kv.CurrentVersion(key); !errors.Is(err, os.ErrNotExist) || ok {
		t.Errorf("published version %v %v", v.Seq, err)
	}
	cold := NewTemporalStore(kv)
	if n, ok, err := cold.PutVersionedIf(key, 1, []byte("overwrite"), 2, "fixture", 1); !errors.Is(err, os.ErrNotExist) || ok || n != 0 {
		t.Errorf("unsafe append %d %v %v", n, ok, err)
	}
	if err := os.Rename(newest+".offline", newest); err != nil {
		t.Fatal(err)
	}
	if v, ok, err := kv.GetVersion(key, 2); err != nil || !ok || string(v.Payload) != "latest" {
		t.Fatalf("lost original: %q %v", v.Payload, err)
	}
	if n, err := cold.PutVersioned(key, []byte("third"), 3, "fixture", 1); err != nil || n != 3 {
		t.Fatal(n, err)
	}
}
