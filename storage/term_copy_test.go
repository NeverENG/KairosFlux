package storage

import (
	"bytes"
	"fmt"
	"reflect"
	"testing"
)

func TestResultBufferOwnership(t *testing.T) {
	rows := []LogEntry{
		{Key: nil, Value: []byte{}},
		{Key: []byte{}, Value: nil},
		{Key: []byte("id"), Value: []byte("1")},
		{Key: []byte("payer"), Value: bytes.Repeat([]byte("a"), 16376)},
		{Key: []byte("owner"), Value: bytes.Repeat([]byte("b"), 65536)},
		{Key: []byte("pending"), Value: []byte("not verified")},
	}
	a, b := copyResult(rows), copyResult(rows)
	if !reflect.DeepEqual(a, rows) || !reflect.DeepEqual(b, rows) {
		t.Fatal("nil, empty or data changed")
	}
	for i, r := range a {
		for _, field := range [][]byte{r.Key, r.Value} {
			if len(r.Key)+len(r.Value) <= 16<<10 && cap(field) != len(field) {
				t.Fatal("append could overwrite another field", i, cap(field), len(field))
			}
			if len(field) > 0 {
				field[0]++
			}
			_ = append(field, 0xff)
		}
		if !reflect.DeepEqual(a[i+1:], rows[i+1:]) {
			t.Fatal("append overwrote a later row", i)
		}
	}
	if !reflect.DeepEqual(b, rows) {
		t.Fatal("writable aliases across copies")
	}
	if copyResult(nil) == nil || copyResult([]LogEntry{{Value: make([]byte, 1<<20)}}) != nil {
		t.Fatal("cache bound")
	}
}

func BenchmarkCursorCopies(b *testing.B) {
	for _, n := range []int{1, 48, 1024, 4096} {
		b.Run(fmt.Sprintf("rows=%d", n), func(b *testing.B) {
			p := wordIndex()
			db := NewEngine(Options{Dir: b.TempDir(), Projection: p, MaxMemTableSize: 10000})
			defer db.Close()
			payload := append([]byte("matched "), bytes.Repeat([]byte("x"), 128)...)
			for i := range n {
				if err := db.Put([]byte(fmt.Sprintf("profile/%07d", i)), payload); err != nil {
					b.Fatal(err)
				}
			}
			c := db.TrackTerms(p.Revision, "matched")
			ctx := b.Context()
			if rows, _, err := c.Read(ctx); err != nil || len(rows) != n {
				b.Fatal(err, len(rows))
			}
			b.ReportAllocs()
			b.SetBytes(int64(n * (len(payload) + 15)))
			for b.Loop() {
				rows, s, err := c.Read(ctx)
				if err != nil || !s.ReusedResult || len(rows) != n || rows[0].Value[0] != 'm' || rows[n-1].Key[0] != 'p' {
					b.Fatal(err, s)
				}
				rows[0].Value[0] = 'X'
				rows[n-1].Key[0] = 'Y'
			}
		})
	}
}
