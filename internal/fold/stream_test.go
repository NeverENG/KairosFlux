package fold

import (
	"testing"

	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

func TestStreamNeedsContiguousVerifiedLeaves(t *testing.T) {
	a := Table{Rows: 1, Paths: [][][]int{{{0}, nil, nil}}}
	b := Table{Rows: 1, Paths: [][][]int{{nil, {0}, nil}}}
	x, _ := a.Encode()
	y, _ := b.Encode()
	id := Series([]string{temporal.HashPayload(x), temporal.HashPayload(y)})
	key := func(i int) []byte { return []byte(temporal.VersionStorageKey(Key(id, i, 2), 1)) }
	version := func(data []byte) []byte {
		return temporal.EncodeVersionRecord(temporal.Version{Payload: data, PersistedHash: temporal.HashPayload(data)})
	}
	for _, first := range [][]byte{nil, version(y), []byte("broken"), version(x)} {
		var s Stream
		if s.Observe(key(1), version(y)) != nil || s.Observe(key(0), first) != nil {
			t.Fatal("partial result")
		}
		result := s.Observe(key(1), version(y))
		if string(first) != string(version(x)) {
			if result != nil {
				t.Fatal("accepted invalid series")
			}
			continue
		}
		out, err := Decode(result)
		if err != nil || out.Rows != 2 || len(out.Paths[0][0]) != 2 || out.Paths[0][0][1] != 1 {
			t.Fatal(out, err)
		}
	}
	for _, bad := range []Table{{}, {Rows: 1, Paths: [][][]int{{{-1}, nil}}}, {Rows: 1, Paths: [][][]int{{{1}, nil}}}, {Rows: 2, Paths: [][][]int{{{1, 0}, nil, nil}}}} {
		if _, err := bad.Encode(); err == nil {
			t.Fatal(bad)
		}
	}
}
