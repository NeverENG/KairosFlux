package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
)

func TestWALApplyOrder(t *testing.T) {
	w, err := NewWAL(filepath.Join(t.TempDir(), "wal.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	key := []byte("profile")
	const count = 512
	seen := make([]string, 0, count)
	var mu sync.Mutex
	rejected := errors.New("projection failed")
	apply := func(_ uint8, _, v []byte) error {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, string(v))
		if string(v) == "0" {
			return rejected
		}
		return nil
	}
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range count {
		wg.Go(func() {
			<-start
			err := w.AppendAndApply(WALOpPut, key, fmt.Appendf(nil, "%d", i), apply)
			if i == 0 && !errors.Is(err, rejected) || i != 0 && err != nil {
				t.Error(i, err)
			}
		})
	}
	close(start)
	wg.Wait()
	var disk []string
	err = w.Replay(func(_ uint8, _, v []byte) error { disk = append(disk, string(v)); return nil })
	if err != nil || len(disk) != count || !slices.Equal(seen, disk) {
		t.Fatal("live publication differs from replay", len(seen), len(disk), err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.AppendAndApply(WALOpPut, key, []byte("late"), apply); !errors.Is(err, os.ErrClosed) {
		t.Fatal(err)
	}
	if len(w.tails) != 0 || len(seen) != count {
		t.Fatal("retained key or late publication")
	}
}
