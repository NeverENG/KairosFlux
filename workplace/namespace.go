package workplace

import (
	"strings"

	"github.com/ChronoBrew/KairosFlux/branch"
	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/evolution"
	"github.com/ChronoBrew/KairosFlux/internal/maintenance"
)

// Translate only the storage address. Content hashes, evidence references,
// logical keys and sequence numbers retain the kernel's existing format.
type namespace struct {
	db     Store
	prefix string
}

func (n *namespace) read(key string, seq uint64, v evidence.Version, ok bool, err error) (evidence.Version, bool, error) {
	if err != nil || !ok {
		return evidence.Version{}, false, err
	}
	if v.LogicalKey != n.prefix+key || v.Seq == 0 || seq != 0 && v.Seq != seq {
		return evidence.Version{}, false, ErrCorrupt
	}
	v.LogicalKey = key
	return v, true, nil
}

func (n *namespace) GetVersion(key string, seq uint64) (evidence.Version, bool, error) {
	if key == "" || seq == 0 {
		return evidence.Version{}, false, ErrInvalid
	}
	v, ok, err := n.db.GetVersion(n.prefix+key, seq)
	return n.read(key, seq, v, ok, err)
}

func (n *namespace) CurrentVersion(key string) (evidence.Version, bool, error) {
	if key == "" {
		return evidence.Version{}, false, ErrInvalid
	}
	v, ok, err := n.db.CurrentVersion(n.prefix + key)
	return n.read(key, 0, v, ok, err)
}

func (n *namespace) PutVersionedIf(key string, expected uint64, data []byte, at int64, source string, schema uint32) (uint64, bool, error) {
	if key == "" {
		return 0, false, ErrInvalid
	}
	if strings.HasPrefix(key, branch.BasisPrefix) {
		if port := maintenance.Open(n.db, n.prefix); port != nil {
			port.Gate.RLock()
			defer port.Gate.RUnlock()
			port.Journal.Lock()
			err := invalidate(port)
			port.Journal.Unlock()
			if err != nil {
				return 0, false, err
			}
			seq, ok, err := n.db.PutVersionedIf(n.prefix+key, expected, data, at, source, schema)
			if ok || err != nil {
				port.Record(key, seq, len(data), err)
			}
			return seq, ok, err
		}
	}
	return n.db.PutVersionedIf(n.prefix+key, expected, data, at, source, schema)
}

func (n *namespace) WatchVersion(key string, s *evolution.Signal) func() {
	return n.db.WatchVersion(n.prefix+key, s)
}

func (n *namespace) ArchiveConcurrency() int {
	if a, ok := n.db.(interface{ ArchiveConcurrency() int }); ok {
		return a.ArchiveConcurrency()
	}
	return 1
}
