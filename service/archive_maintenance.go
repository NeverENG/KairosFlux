package service

import (
	"errors"
	"os"

	"github.com/ChronoBrew/KairosFlux/internal/maintenance"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/storage"
)

// Only a local WAL owner can coordinate all publishers with retirement.
func (s *TemporalStore) ArchiveMaintenance(_ maintenance.Access, scope string) *maintenance.Port {
	k, ok := s.store.(*KVServer)
	if !ok || k.raft != nil || k.wal == nil {
		return nil
	}
	gate, _ := s.archiveGates.LoadOrStore(scope, new(maintenance.Scope))
	prefix := scope + "kf:maintenance:v1:"
	return &maintenance.Port{
		Load: func(name string) ([]byte, error) {
			data, err := k.storage.Get([]byte(prefix + name))
			if errors.Is(err, storage.ErrKeyNotFound) {
				return nil, nil
			}
			return data, err
		},
		Save: func(name string, data []byte) error {
			return k.Write(Command{Type: CommandPut, Key: []byte(prefix + name), Value: data})
		},
		Scope:  gate.(*maintenance.Scope),
		Scan:   k.ScanRawEach,
		Merges: k.storage.Compactions(),
		Retire: func(key, digest string) error { return s.retireImmutable(k, key, digest) },
	}
}

func (s *TemporalStore) retireImmutable(k *KVServer, key, digest string) error {
	lock := s.lockFor(key)
	lock.Lock()
	defer lock.Unlock()
	cur, err := s.currentPointer(key)
	if err != nil {
		return err
	}
	if cur.Seq != 0 && (cur.Seq != 1 || cur.PayloadHash != digest) {
		return ErrInvalidCurrent
	}
	v, found, err := k.GetVersion(key, 1)
	if err != nil {
		return err
	}
	if !found || v.PersistedHash != digest || v.PayloadHash() != digest {
		return ErrCorruptVersion
	}
	if k.closing.Load() {
		return os.ErrClosed
	}
	// Reverse publication order. A torn tail may leave an unpointed
	// immutable version. Inventory includes those on the next pass.
	k.cpMu.RLock()
	err = k.wal.AppendPairAndApply(
		storage.WALRecord{Op: storage.WALOpDelete, Key: []byte(temporal.CurrentStorageKey(key))},
		storage.WALRecord{Op: storage.WALOpDelete, Key: []byte(temporal.VersionStorageKey(key, 1))}, k.publishRecord)
	k.cpMu.RUnlock()
	s.seqCache.Delete(key)
	if err == nil {
		k.maybeCheckpoint(2)
	}
	return err
}
