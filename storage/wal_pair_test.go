package storage

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
)

func TestWALPairOrdering(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ordered.log")
	w, err := NewWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	const n = 512
	var wg sync.WaitGroup
	start := make(chan struct{})
	var mu sync.Mutex
	live := map[string][]string{}
	apply := func(_ uint8, k, v []byte) error {
		mu.Lock()
		defer mu.Unlock()
		live[string(k)] = append(live[string(k)], string(v))
		return nil
	}
	for j := range n {
		wg.Go(func() {
			a, b := []byte("a"), []byte("b")
			if j%2 != 0 {
				a, b = b, a
			}
			body := fmt.Appendf(nil, "%d", j)
			<-start
			var err error
			if j%4 == 0 {
				err = w.AppendAndApply(WALOpPut, a, append(body, 's'), apply)
			} else {
				err = w.AppendPairAndApply(WALRecord{WALOpPut, a, body}, WALRecord{WALOpPut, b, body}, apply)
			}
			if err != nil {
				t.Error(err)
			}
		})
	}
	close(start)
	wg.Wait()
	if len(w.tails) != 0 {
		t.Fatal("pending publications")
	}
	disk := map[string][]string{}
	count := 0
	var pending string
	err = w.Replay(func(_ uint8, k, v []byte) error {
		count++
		if pending != "" {
			if pending != string(v) {
				return fmt.Errorf("interleaved pair: %s, %s", pending, v)
			}
			pending = ""
		} else if v[len(v)-1] != 's' {
			pending = string(v)
		}
		disk[string(k)] = append(disk[string(k)], string(v))
		return nil
	})
	if err != nil || pending != "" || count != n+n*3/4 || !reflect.DeepEqual(live, disk) {
		t.Fatal("live order differs from replay", err, count, pending)
	}
}

func TestWALPairCompatibility(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal")
	old := encodeRecord(WALOpPut, []byte("old"), []byte("legacy"))
	if err := os.WriteFile(path, old, filePerm); err != nil {
		t.Fatal(err)
	}
	w, err := NewWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	first := WALRecord{WALOpPut, []byte("version"), bytes.Repeat([]byte("v"), walBufferSize+1)}
	second := WALRecord{WALOpPut, []byte("head"), []byte("1")}
	if w.AppendPairAndApply(first, first, nil) == nil || w.AppendPairAndApply(first, WALRecord{Op: 99}, nil) == nil {
		t.Fatal("invalid pair accepted")
	}
	failed := errors.New("projection failed")
	calls := 0
	err = w.AppendPairAndApply(first, second, func(_ uint8, k, v []byte) error {
		calls++
		return failed
	})
	if !errors.Is(err, failed) || calls != 1 || len(w.tails) != 0 {
		t.Fatal(err, calls, len(w.tails))
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.AppendPairAndApply(first, second, nil); !errors.Is(err, os.ErrClosed) {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	want := bytes.Join([][]byte{old, encodeRecord(first.Op, first.Key, first.Value), encodeRecord(second.Op, second.Key, second.Value)}, nil)
	if err != nil || !bytes.Equal(raw, want) {
		t.Fatal("WAL format changed", err, len(raw))
	}
}
