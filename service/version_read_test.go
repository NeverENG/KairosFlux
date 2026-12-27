package service

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/storage"
)

func TestGetVersionRawBoundary(t *testing.T) {
	kv := setupTemporalTest(t)
	key := temporal.VersionStorageKey("e", 2)
	// The missing physical key is also a valid logical key with its own current.
	if _, err := NewTemporalStore(kv).PutVersioned(key, temporal.EncodeVersionValue(3, []byte("wrong")), 4, "test", 1); err != nil {
		t.Fatal(err)
	}
	if _, found, err := kv.GetVersion("e", 2); found || err != nil {
		t.Fatalf("unexpected fallback: %v %v", found, err)
	}
	legacy := temporal.EncodeVersionValue(5, []byte("old"))
	if err := kv.storage.Put([]byte(key), legacy); err != nil {
		t.Fatal(err)
	}
	if v, found, err := kv.GetVersion("e", 2); err != nil || !found || string(v.Payload) != "old" || v.PersistedHash != "" {
		t.Fatalf("legacy: %+v %v", v, err)
	}
	for _, bad := range [][]byte{{1}, temporal.EncodeVersionRecord(temporal.Version{Payload: []byte("bad"), PersistedHash: temporal.HashPayload([]byte("good"))}), temporal.EncodeVersionRecord(temporal.Version{})} {
		if err := kv.storage.Put([]byte(key), bad); err != nil {
			t.Fatal(err)
		}
		if _, found, err := kv.GetVersion("e", 2); found || !errors.Is(err, ErrCorruptVersion) {
			t.Fatalf("bad record: %v %v", found, err)
		}
	}
}

func TestGetVersionAfterCompaction(t *testing.T) {
	dir := t.TempDir()
	opts := storage.Options{Dir: dir, MaxCompactionSize: 2}
	kv := &KVServer{storage: storage.NewEngine(opts)}
	defer kv.Close()
	for seq := uint64(1); seq <= 2; seq++ {
		payload := []byte{byte(seq)}
		value := temporal.EncodeVersionRecord(temporal.Version{Payload: payload, PersistedHash: temporal.HashPayload(payload)})
		if err := kv.storage.Put([]byte(temporal.VersionStorageKey("e", seq)), value); err != nil {
			t.Fatal(err)
		}
		kv.storage.Flush()
	}
	kv.storage.CompactSSTable(0)
	if paths, err := filepath.Glob(filepath.Join(dir, "*_L1_*.sst")); err != nil || len(paths) != 1 {
		t.Fatalf("expected one merged L1 file: %v %v", paths, err)
	}
	for seq := uint64(1); seq <= 2; seq++ {
		v, ok, err := kv.GetVersion("e", seq)
		if err != nil || !ok || len(v.Payload) != 1 || v.Payload[0] != byte(seq) {
			t.Fatalf("seq %d: %+v %v", seq, v, err)
		}
	}
}

func TestCurrentVersionRequiresPublishedPointer(t *testing.T) {
	kv := setupTemporalTest(t)
	if _, err := NewTemporalStore(kv).PutVersioned("head", []byte("one"), 1, "test", 1); err != nil {
		t.Fatal(err)
	}
	if err := kv.storage.Put([]byte(temporal.VersionStorageKey("head", 2)), temporal.EncodeVersionValue(2, []byte("orphan"))); err != nil {
		t.Fatal(err)
	}
	if v, ok, err := kv.CurrentVersion("head"); err != nil || !ok || v.Seq != 1 {
		t.Fatal(v, err)
	}
	bad := temporal.EncodeCurrentValue(temporal.CurrentValue{Seq: 2, PayloadHash: temporal.HashPayload([]byte("other"))})
	if err := kv.storage.Put([]byte(temporal.CurrentStorageKey("head")), bad); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := kv.CurrentVersion("head"); ok || !errors.Is(err, ErrCorruptVersion) {
		t.Fatal(err)
	}
}
