package service

import (
	"fmt"
	"os"
	"sync"
	"testing"

	"github.com/ChronoBrew/KairosFlux/storage"
)

// Stop the WAL at every byte of an unacknowledged replacement. Even a
// complete orphan version must not influence the visible head or next CAS.
func TestVersionPairTornSuffix(t *testing.T) {
	const key = "payer"
	cfg := closeConfig(t.TempDir())
	db, err := NewKVServerWithConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ts := NewTemporalStore(db)
	if n, err := ts.PutVersioned(key, []byte("confirmed"), 1, "test", 1); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	info, err := os.Stat(cfg.WALPath)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := ts.PutVersioned(key, []byte("pending"), 2, "test", 1); err != nil || n != 2 {
		t.Fatal(n, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(cfg.WALPath)
	if err != nil || len(data) <= int(info.Size()) {
		t.Fatal(len(data), err)
	}
	t.Logf("replacement bytes=%d", len(data)-int(info.Size()))
	for cut := int(info.Size()); cut <= len(data); cut++ {
		path := closeConfig(t.TempDir())
		if err := os.WriteFile(path.WALPath, data[:cut], 0600); err != nil {
			t.Fatal(err)
		}
		open := func() *KVServer {
			kv, err := NewKVServerWithConfig(path)
			if err != nil {
				t.Fatal(cut, err)
			}
			return kv
		}
		db := open()
		seq, want := uint64(1), "confirmed"
		if cut == len(data) {
			seq, want = 2, "pending"
		}
		head, found, err := db.CurrentVersion(key)
		if err != nil || !found || head.Seq != seq || string(head.Payload) != want {
			t.Fatal(cut, head, found, err)
		}
		n, ok, err := NewTemporalStore(db).PutVersionedIf(key, seq, []byte("restored"), 3, "test", 1)
		if err != nil || !ok || n != seq+1 {
			t.Fatal(cut, n, ok, err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		db = open()
		head, found, err = db.CurrentVersion(key)
		if err != nil || !found || head.Seq != n || string(head.Payload) != "restored" {
			t.Fatal(cut, head, found, err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestVersionPairCloseDuringApply(t *testing.T) {
	cfg := closeConfig(t.TempDir())
	var db *KVServer
	var err, closeErr error
	var once sync.Once
	p := storage.Projection{Revision: "close", Terms: func(_, _ []byte, emit func(string)) error {
		once.Do(func() { closeErr = db.Close() })
		return nil
	}}
	db, err = NewKVServerWithProjection(cfg, p)
	if err != nil {
		t.Fatal(err)
	}
	seq, err := NewTemporalStore(db).PutVersioned("payer", []byte("verified"), 1, "test", 1)
	if err != nil || seq != 1 || closeErr != nil || !db.closing.Load() {
		t.Fatal(seq, err, closeErr)
	}
	fresh, err := NewKVServerWithConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	v, ok, err := fresh.CurrentVersion("payer")
	if err != nil || !ok || v.Seq != seq || string(v.Payload) != "verified" {
		t.Fatal(v, ok, err)
	}
}

// A checkpoint may run between calls but cannot capture only the first
// publication. Exercise shared and independent logical keys under pressure.
func TestVersionPairCheckpoint(t *testing.T) {
	cfg := closeConfig(t.TempDir())
	cfg.MemTableMaxInflightBytes = 4096
	db, err := NewKVServerWithConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	const workers, waves = 16, 16
	ts := NewTemporalStore(db)
	var wg sync.WaitGroup
	ready := make(chan struct{})
	type id struct {
		key string
		seq uint64
	}
	writes := make(map[id]string)
	var mu sync.Mutex
	for j := range workers {
		wg.Go(func() {
			<-ready
			key := fmt.Sprintf("p%d", j%4)
			for i := range waves {
				payload := fmt.Sprintf("%d/%d", j, i)
				n, err := ts.PutVersioned(key, []byte(payload), int64(i+1), "test", 1)
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				writes[id{key, n}] = payload
				mu.Unlock()
				if i == j {
					db.Checkpoint()
				}
			}
		})
	}
	close(ready)
	wg.Wait()
	if len(writes) != workers*waves {
		t.Fatal(len(writes))
	}
	db.Checkpoint()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	fresh, err := NewKVServerWithConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	for k, want := range writes {
		v, ok, err := fresh.GetVersion(k.key, k.seq)
		if err != nil || !ok || string(v.Payload) != want {
			t.Fatal(k, want, v, ok, err)
		}
		if k.seq == workers*waves/4 {
			head, ok, err := fresh.CurrentVersion(k.key)
			if err != nil || !ok || head.Seq != k.seq || string(head.Payload) != want {
				t.Fatal(k, want, head, err)
			}
		}
	}
}

// The WAL already contains both records when the head is about to enter
// memory. Readers still see the first revision, and checkpoint is excluded.
func TestVersionPairPublicationBoundary(t *testing.T) {
	cfg := closeConfig(t.TempDir())
	const key = "payer"
	var db *KVServer
	var err error
	var inside bool
	observed := false
	p := storage.Projection{Revision: "pair", Terms: func(k, v []byte, emit func(string)) error {
		if !inside || string(k) != "payer:current" {
			return nil
		}
		observed = true
		if db.cpMu.TryLock() {
			db.cpMu.Unlock()
			t.Error("checkpoint entered during publication")
		}
		current, ok, err := db.CurrentVersion(key)
		if err != nil || !ok || current.Seq != 1 {
			t.Error(current, ok, err)
		}
		next, ok, err := db.GetVersion(key, 2)
		if err != nil || !ok || string(next.Payload) != "pending" {
			t.Error(next, ok, err)
		}
		records := 0
		if err := db.wal.Replay(func(uint8, []byte, []byte) error { records++; return nil }); err != nil || records != 4 {
			t.Error(records, err)
		}
		return nil
	}}
	db, err = NewKVServerWithProjection(cfg, p)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ts := NewTemporalStore(db)
	if _, err := ts.PutVersioned(key, []byte("confirmed"), 1, "test", 1); err != nil {
		t.Fatal(err)
	}
	inside = true
	if _, err := ts.PutVersioned(key, []byte("pending"), 2, "test", 1); err != nil {
		t.Fatal(err)
	}
	inside = false
	head, ok, err := db.CurrentVersion(key)
	if !observed || err != nil || !ok || head.Seq != 2 {
		t.Fatal(observed, head, err)
	}
}
