package service

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/ChronoBrew/KairosFlux/config"
	"github.com/ChronoBrew/KairosFlux/evidence"
)

type snapshotStore struct {
	*KVServer
	*TemporalStore
}

// Keep one cut in L1 only, another in the WAL only. Recovery must resolve
// both and their blocks, without consulting the current pointer.
func TestSnapshotAcrossCheckpointAndCompaction(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg := &config.GlobalConfig{Mode: config.ModeStandalone, WALPath: filepath.Join(dir, "wal.log"), SSTablePath: dir, MaxCompactionSize: 2}
	open := func() snapshotStore {
		kv, err := NewKVServerWithConfig(cfg)
		if err != nil {
			t.Fatal(err)
		}
		return snapshotStore{kv, NewTemporalStore(kv)}
	}
	db := open()
	defer func() { db.Close() }()
	var ids []string
	for i, value := range []string{"one", "two", "three"} {
		data := []byte(value)
		seq, err := db.PutVersioned("key", data, int64(50-i), "source", 1)
		if err != nil {
			t.Fatal(err)
		}
		c := evidence.Cut{Name: "s", Position: value, Complete: true, Refs: []evidence.Ref{evidence.Pin("key", seq, data)}}
		s, err := evidence.Capture(ctx, db, evidence.Scope{Name: "scope", Until: 100}, evidence.Source{Cut: c, Reader: db})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, s.ID())
		if i < 2 {
			db.storage.Flush()
		}
		if i == 1 {
			db.storage.CompactSSTable(0)
			files, err := filepath.Glob(filepath.Join(dir, "*_L1_*.sst"))
			if err != nil || len(files) != 1 {
				t.Fatalf("L1: %v %v", files, err)
			}
			db.Checkpoint()
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = open()
	for i, id := range ids {
		s, err := evidence.Open(ctx, db, id)
		if err != nil {
			t.Fatal(i, err)
		}
		c := s.Cuts()[0]
		data, err := s.Resolve(c.Refs[0])
		if err != nil || string(data) != c.Position || c.Refs[0].Seq != uint64(i+1) {
			t.Fatal(i, c, err)
		}
	}
}
