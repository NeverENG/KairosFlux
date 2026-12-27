// Package immutable shares verified create-only records across kernel archives.
package immutable

import (
	"bytes"
	"errors"
	"fmt"
	"time"

	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

var ErrEvidence = errors.New("evidence: unavailable or mismatched record")

type Version = temporal.Version
type Reader interface {
	GetVersion(string, uint64) (Version, bool, error)
}

type Archive interface {
	Reader
	PutVersionedIf(string, uint64, []byte, int64, string, uint32) (uint64, bool, error)
}

// Read returns a private copy for consumers retaining bytes across reads.
func Read(reader Reader, key string, seq uint64, hash string) ([]byte, error) {
	data, err := ReadView(reader, key, seq, hash)
	if err != nil {
		return nil, err
	}
	return bytes.Clone(data), nil
}

// ReadView verifies the same binding as Read but borrows the payload for
// immediate, read-only decoding. Do not keep it across another reader call.
func ReadView(reader Reader, key string, seq uint64, hash string) ([]byte, error) {
	v, ok, err := reader.GetVersion(key, seq)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrEvidence, err)
	}
	if !ok || v.LogicalKey != key || v.Seq != seq || v.PayloadHash() != hash || v.PersistedHash != "" && v.PersistedHash != hash {
		return nil, ErrEvidence
	}
	return v.Payload[:len(v.Payload):len(v.Payload)], nil
}

func Put(a Archive, key, hash string, data []byte, source string) error {
	seq, created, err := a.PutVersionedIf(key, 0, data, time.Now().UnixNano(), source, 1)
	if err != nil {
		return err
	}
	if created && seq != 1 {
		return ErrEvidence
	}
	if created {
		return nil
	}
	_, err = ReadView(a, key, 1, hash)
	return err
}
