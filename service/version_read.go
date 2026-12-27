package service

import (
	"bytes"
	"errors"

	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/storage"
)

// ErrCorruptVersion indicates an unreadable envelope or a payload digest mismatch.
var ErrCorruptVersion = errors.New("kairosflux: corrupt version record")

// GetVersion reads one physical version. KVServer.Get would fall back to
// treating a missing version key as the name of another logical record.
func (k *KVServer) GetVersion(logical string, seq uint64) (temporal.Version, bool, error) {
	if seq == 0 {
		return temporal.Version{}, false, nil
	}
	raw, err := k.storage.Get([]byte(temporal.VersionStorageKey(logical, seq)))
	if errors.Is(err, storage.ErrKeyNotFound) {
		return temporal.Version{}, false, nil
	}
	if err != nil {
		return temporal.Version{}, false, err
	}
	v, ok := temporal.DecodeCheckedVersion(raw)
	if !ok {
		return temporal.Version{}, false, ErrCorruptVersion
	}
	v.LogicalKey, v.Seq = logical, seq
	v.Payload = bytes.Clone(v.Payload)
	return v, true, nil
}

// CurrentVersion follows the published pointer and verifies its binding. A
// version whose pointer write failed must not become visible as a branch head.
func (k *KVServer) CurrentVersion(logical string) (temporal.Version, bool, error) {
	raw, err := k.storage.Get([]byte(temporal.CurrentStorageKey(logical)))
	if errors.Is(err, storage.ErrKeyNotFound) {
		return temporal.Version{}, false, nil
	}
	if err != nil {
		return temporal.Version{}, false, err
	}
	c, ok := temporal.DecodeCurrentValue(raw)
	if !ok || c.Seq == 0 {
		return temporal.Version{}, false, ErrCorruptVersion
	}
	v, found, err := k.GetVersion(logical, c.Seq)
	if err != nil {
		return temporal.Version{}, false, err
	}
	if !found || c.PayloadHash != v.PayloadHash() {
		return temporal.Version{}, false, ErrCorruptVersion
	}
	return v, true, nil
}
