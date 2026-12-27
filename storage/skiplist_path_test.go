package storage

import (
	"bytes"
	"math/rand"
	"testing"
)

func TestSkipListWritePaths(t *testing.T) {
	for _, height := range []int{1, 2, 32, 65} {
		s := newSkipList(height, 0.5)
		model := map[byte][]byte{}
		verify := func() {
			t.Helper()
			n := 0
			var total int64
			for p := s.head.Next[0]; p != nil; p = p.Next[0] {
				v, ok := model[p.Key[0]]
				if !ok || (v == nil) != (p.Value == nil) || !bytes.Equal(v, p.Value) {
					t.Fatal("wrong value", p.Key, p.Value)
				}
				n++
				total += int64(len(p.Key) + len(v))
				if n > len(model) {
					t.Fatal("cycle or extra row")
				}
			}
			if n != len(model) || s.size != n || s.byteSize != total {
				t.Fatal(n, len(model), s.size, s.byteSize, total)
			}
			for i := range height {
				last := s.head
				for p := last.Next[i]; p != nil; p = p.Next[i] {
					if last != s.head && bytes.Compare(last.Key, p.Key) >= 0 {
						t.Fatal("out of order", i)
					}
					last = p
				}
				if last != s.tails[i] || (last == s.head) != (i >= s.level) {
					t.Fatal("stale tail", i)
				}
			}
		}
		put := func(k byte, v []byte) {
			prev, ok := model[k]
			want := len(v) - len(prev)
			if !ok {
				want++
			}
			if got := s.insert([]byte{k}, v); got != int64(want) {
				t.Fatalf("key %d delta %d want %d", k, got, want)
			}
			model[k] = v
		}
		remove := func(k byte) {
			_, ok := model[k]
			if s.delete([]byte{k}) != ok {
				t.Fatal("wrong deletion", k)
			}
			delete(model, k)
		}
		remove(0)
		for i := 0; i < 256; i += 2 {
			put(byte(i), []byte{1})
		}
		for i := 1; i < 256; i += 2 {
			put(byte(i), nil)
		}
		put(255, []byte{})
		verify()
		rng := rand.New(rand.NewSource(42))
		for i := range 8192 {
			k := byte(rng.Intn(256))
			switch rng.Intn(4) {
			case 0:
				remove(k)
			case 1:
				put(k, nil)
			case 2:
				put(k, []byte{})
			default:
				put(k, []byte{byte(i), k})
			}
			if i%97 == 0 {
				verify()
			}
		}
		for i := 255; i >= 0; i-- {
			remove(byte(i))
			verify()
		}
		put(0, nil)
		verify()
	}
}
