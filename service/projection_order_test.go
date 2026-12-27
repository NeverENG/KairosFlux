package service

import (
	"bytes"
	"errors"
	"path/filepath"
	"testing"
	"testing/synctest"

	"github.com/ChronoBrew/KairosFlux/config"
	"github.com/ChronoBrew/KairosFlux/storage"
)

func TestProjectionWriteOrder(t *testing.T) {
	for _, tc := range []struct {
		name  string
		op    CommandType
		value []byte
	}{
		{"overwrite", CommandPut, []byte("new")},
		{"delete", CommandDelete, nil},
		{"tombstone", CommandPut, nil},
		{"empty", CommandPut, []byte{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			cfg := config.New(config.WithMode(config.ModeStandalone), config.WithWALPath(filepath.Join(dir, "wal.log")), config.WithSSTablePath(dir))
			key := []byte("profile\x00subject")
			check := func(db *KVServer) {
				t.Helper()
				live, err := db.storage.Get(key)
				if tc.value == nil {
					if !errors.Is(err, storage.ErrKeyNotFound) {
						t.Fatalf("tombstone: %q %v", live, err)
					}
				} else if err != nil || live == nil || !bytes.Equal(live, tc.value) {
					t.Fatalf("got %q %v want %q", live, err, tc.value)
				}
				rows, _, err := db.storage.LookupTerms(t.Context(), "order", "old")
				if err != nil || len(rows) != 0 {
					t.Fatal("stale evidence", rows, err)
				}
			}
			p := storage.Projection{Revision: "order", Terms: func(_, v []byte, emit func(string)) error { emit(string(v)); return nil }}
			synctest.Test(t, func(t *testing.T) {
				pause := make(chan struct{})
				delayed := p
				delayed.Terms = func(k, v []byte, emit func(string)) error {
					if string(v) == "old" {
						<-pause
					}
					return p.Terms(k, v, emit)
				}
				kv, err := NewKVServerWithProjection(cfg, delayed)
				if err != nil {
					t.Fatal(err)
				}
				defer kv.Close()
				write := func(cmd Command) <-chan error {
					ch := make(chan error, 1)
					go func() { ch <- kv.Write(cmd) }()
					return ch
				}
				first := write(Command{Type: CommandPut, Key: key, Value: []byte("old")})
				synctest.Wait()
				second := write(Command{Type: tc.op, Key: bytes.Clone(key), Value: tc.value})
				other := write(Command{Type: CommandPut, Key: []byte("profile"), Value: []byte("independent")})
				synctest.Wait()
				// All three records should be durable. Only the unrelated key may publish.
				records := 0
				err = kv.wal.Replay(func(_ uint8, _, _ []byte) error { records++; return nil })
				if err != nil || records != 3 || len(first) != 0 || len(second) != 0 || len(other) != 1 {
					t.Errorf("records=%d err=%v completions=%d/%d/%d", records, err, len(first), len(second), len(other))
				}
				close(pause)
				for _, ch := range []<-chan error{first, second, other} {
					if err := <-ch; err != nil {
						t.Fatal(err)
					}
				}
				check(kv)
			})
			// Check both the original WAL and a checkpoint rewritten from the recovered view.
			for i := range 2 {
				db, err := NewKVServerWithProjection(cfg, p)
				if err != nil {
					t.Fatal(err)
				}
				check(db)
				if i == 0 {
					db.Checkpoint()
				}
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
