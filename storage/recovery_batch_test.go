package storage

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"
)

func TestRecoveryRespectsCredits(t *testing.T) {
	for _, budget := range []int64{128, 1 << 20} {
		t.Run(fmt.Sprint(budget), func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "wal.log")
			w, err := NewWAL(path)
			if err != nil {
				t.Fatal(err)
			}
			var rows []WALRecord
			for i := range 32 {
				rows = append(rows, WALRecord{WALOpPut, []byte(fmt.Sprint(i)), bytes.Repeat([]byte{byte(i)}, 32)})
			}
			rows = append(rows, WALRecord{WALOpDelete, []byte("2"), nil}, WALRecord{WALOpPut, []byte("3"), []byte{}})
			if err := w.Rewrite(rows); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			m := NewEngine(Options{Dir: dir, MaxMemTableSize: 4, MaxInflightBytes: budget})
			defer m.Close()
			w, err = m.RecoverWAL(path)
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			if m.credits.Used() > budget {
				t.Fatal(m.credits.Used())
			}
			if budget > 1024 && len(m.SnapshotLive()) != 32 {
				t.Fatal("premature replay flush")
			}
			for i := range 32 {
				got, err := m.Get(rows[i].Key)
				if i == 2 {
					if err != ErrKeyNotFound {
						t.Fatal(got, err)
					}
					continue
				}
				if err != nil || got == nil || i == 3 && len(got) != 0 || i != 3 && !bytes.Equal(got, rows[i].Value) {
					t.Fatal(i, got, err)
				}
			}
		})
	}
}
