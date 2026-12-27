package service

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ChronoBrew/KairosFlux/config"
	"github.com/ChronoBrew/KairosFlux/storage"
)

func closeConfig(dir string) *config.GlobalConfig {
	return config.New(config.WithMode(config.ModeStandalone), config.WithWALPath(filepath.Join(dir, "wal.log")), config.WithSSTablePath(dir))
}

// The first projection owns all credit. A same-key tombstone waits for
// publication, other keys wait for credit. All records have already synced.
func TestStandaloneDurableClose(t *testing.T) {
	cfg := closeConfig(t.TempDir())
	cfg.MemTableMaxInflightBytes = 2
	const peers = 32
	synctest.Test(t, func(t *testing.T) {
		resume := make(chan struct{})
		p := storage.Projection{Revision: "closing", Terms: func(k, v []byte, emit func(string)) error {
			if string(k) == "a" {
				<-resume
			}
			emit(string(v))
			return nil
		}}
		kv, err := NewKVServerWithProjection(cfg, p)
		if err != nil {
			t.Fatal(err)
		}
		results := make(chan error, peers+2)
		start := func(c Command) { go func() { results <- kv.Write(c) }() }
		start(Command{Type: CommandPut, Key: []byte("a"), Value: []byte("v")})
		synctest.Wait()
		start(Command{Type: CommandDelete, Key: []byte("a")})
		for i := range peers {
			start(Command{Type: CommandPut, Key: fmt.Appendf(nil, "k%d", i), Value: []byte("w")})
		}
		synctest.Wait()
		// Advance virtual time through the bounded group-commit timer.
		// All calls must still be waiting for publication, as verified below.
		time.Sleep(time.Millisecond)
		synctest.Wait()
		n := 0
		err = kv.wal.Replay(func(uint8, []byte, []byte) error { n++; return nil })
		if err != nil || n != peers+2 || len(results) != 0 {
			t.Errorf("wal=%d err=%v returned=%d", n, err, len(results))
		}
		if err := kv.Close(); err != nil {
			t.Error(err)
		}
		if err := kv.Write(Command{Type: CommandPut, Key: []byte("late"), Value: []byte("late")}); !errors.Is(err, os.ErrClosed) {
			t.Error("late submission", err)
		}
		close(resume)
		rejected := 0
		for range peers + 2 {
			if err := <-results; err != nil {
				rejected++
			}
		}
		if rejected != 0 {
			t.Errorf("rejected %d/%d synced operations", rejected, n)
		}
		kv.Checkpoint()
	})
	cfg.MemTableMaxInflightBytes = 1 << 20
	db, err := NewKVServerWithConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, k := range []string{"a", "late"} {
		if _, err := db.Get([]byte(k)); !errors.Is(err, storage.ErrKeyNotFound) {
			t.Error(k, err)
		}
	}
	for i := range peers {
		if v, err := db.Get(fmt.Appendf(nil, "k%d", i)); err != nil || !bytes.Equal(v, []byte("w")) {
			t.Fatal(i, v, err)
		}
	}
}

func TestStandaloneCloseFromProjection(t *testing.T) {
	cfg := closeConfig(t.TempDir())
	var kv *KVServer
	var err, closeErr error
	p := storage.Projection{Revision: "closing", Terms: func(_, v []byte, emit func(string)) error {
		closeErr = kv.Close()
		return nil
	}}
	kv, err = NewKVServerWithProjection(cfg, p)
	if err != nil {
		t.Fatal(err)
	}
	cmd := Command{Type: CommandPut, Key: []byte("profile"), Value: []byte("verified")}
	if err := kv.Write(cmd); err != nil || closeErr != nil {
		t.Errorf("write=%v close=%v", err, closeErr)
	}
	fresh, err := NewKVServerWithConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	if got, err := fresh.Get(cmd.Key); err != nil || !bytes.Equal(got, cmd.Value) {
		t.Fatal(got, err)
	}
}

// Race admission, shutdown and checkpoint. The exact split can vary but
// the set of successful writes must equal the recovered set.
func TestStandaloneCloseBurst(t *testing.T) {
	cfg := closeConfig(t.TempDir())
	kv, err := NewKVServerWithConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	const n = 768
	keys := make([][]byte, n)
	replies := make([]error, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	var first sync.Once
	ack := make(chan struct{})
	for i := range n {
		keys[i] = fmt.Appendf(nil, "profile/%04d", i)
		wg.Go(func() {
			<-start
			replies[i] = kv.Write(Command{Type: CommandPut, Key: keys[i], Value: keys[i]})
			if replies[i] == nil {
				first.Do(func() { close(ack) })
			}
		})
	}
	close(start)
	select {
	case <-ack:
	case <-time.After(5 * time.Second):
		_ = kv.Close()
		t.Fatal("no successful write")
	}
	wg.Go(kv.Checkpoint)
	for range 8 {
		wg.Go(func() {
			if err := kv.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	reopened, err := NewKVServerWithConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	accepted := 0
	for i, reply := range replies {
		v, readErr := reopened.Get(keys[i])
		if reply == nil {
			accepted++
			if readErr != nil || !bytes.Equal(v, keys[i]) {
				t.Fatalf("acknowledged key %d missing: %v", i, readErr)
			}
		} else if !errors.Is(reply, os.ErrClosed) || !errors.Is(readErr, storage.ErrKeyNotFound) {
			t.Fatalf("key %d reply=%v recovered=%q err=%v", i, reply, v, readErr)
		}
	}
	t.Logf("accepted=%d rejected=%d", accepted, n-accepted)
}
