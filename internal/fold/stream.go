package fold

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"hash"
	"strconv"

	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

const Prefix = "kf:fold:v1:"

// Series identifies an ordered vector of fixed-width leaf digests.
func Series(hashes []string) string {
	h := sha256.New()
	for _, s := range hashes {
		h.Write([]byte(s))
	}
	return hex.EncodeToString(h.Sum(nil))
}

func Key(id string, i, n int) string { return fmt.Sprintf("%s%s:%016x:%016x", Prefix, id, i, n) }

// Stream consumes winning physical entries only. A partial series emits
// nothing. At most one accumulator is live, independent of SST size.
type Stream struct {
	id          string
	next, count int
	sum         hash.Hash
	table       Table
}

func (s *Stream) Observe(k, v []byte) []byte {
	if !bytes.HasPrefix(k, []byte(Prefix)) {
		return nil
	}
	key, seq, ok := temporal.ParseVersionStorageKey(string(k))
	if !ok || seq != 1 || len(key) != len(Prefix)+64+34 {
		return nil
	}
	rest := key[len(Prefix):]
	id := rest[:64]
	idx, e1 := strconv.ParseUint(rest[65:81], 16, 63)
	count, e2 := strconv.ParseUint(rest[82:], 16, 63)
	if e1 != nil || e2 != nil || count < 2 || count > FanIn || idx >= count || key != Key(id, int(idx), int(count)) {
		return nil
	}
	if idx == 0 {
		*s = Stream{id: id, count: int(count), sum: sha256.New()}
	}
	if s.id != id || s.next != int(idx) || s.count != int(count) {
		return nil
	}
	if len(v) > MaxBytes+1024 {
		return nil
	}
	version, ok := temporal.DecodeCheckedVersion(v)
	if !ok {
		return nil
	}
	t, err := Decode(version.Payload)
	if err != nil {
		return nil
	}
	if idx > 0 {
		t, err = s.table.Then(t)
		if err != nil {
			return nil
		}
	}
	s.table = t
	s.sum.Write([]byte(version.PayloadHash()))
	s.next++
	if s.next != s.count || hex.EncodeToString(s.sum.Sum(nil)) != id {
		return nil
	}
	b, _ := t.Encode()
	return b
}
