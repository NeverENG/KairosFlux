package immutable

import (
	"errors"
	"testing"
)

type lendingReader struct{ v Version }

func (r lendingReader) GetVersion(string, uint64) (Version, bool, error) { return r.v, true, nil }

func TestVerifiedOwnership(t *testing.T) {
	v := Version{LogicalKey: "cut", Seq: 1, Payload: make([]byte, 3, 32)}
	copy(v.Payload, "old")
	v.PersistedHash = v.PayloadHash()
	r := lendingReader{v}
	saved, err := Read(r, "cut", 1, v.PersistedHash)
	if err != nil {
		t.Fatal(err)
	}
	view, err := ReadView(r, "cut", 1, v.PersistedHash)
	if err != nil || len(view) != 3 || cap(view) != 3 || &view[0] != &v.Payload[0] {
		t.Fatal("expected bounded view", err)
	}
	copy(v.Payload, "new")
	if string(saved) != "old" {
		t.Fatal("retained snapshot changed")
	}
	for _, read := range []func(Reader, string, uint64, string) ([]byte, error){Read, ReadView} {
		for _, hash := range []string{v.PersistedHash, v.PayloadHash()} {
			if data, err := read(r, "cut", 1, hash); data != nil || !errors.Is(err, ErrEvidence) {
				t.Fatal(data, err)
			}
		}
	}
}
