// Package maintenance connects archive owners to a local engine. The access
// argument keeps raw retirement out of the public database API.
package maintenance

import (
	"sync"

	"github.com/ChronoBrew/KairosFlux/evolution"
)

type Access struct{}
type Provider interface{ ArchiveMaintenance(Access, string) *Port }

// Scope is shared by all handles of one archive. Readers only need to
// exclude physical retirement, not inventory or reference propagation.
type Scope struct {
	Gate, Readers sync.RWMutex
	Memo          Observer // replaced under Gate.Lock
}

// Observer only receives committed metadata or an ambiguous write error.
// Calls may overlap while the publisher holds Gate.RLock.
type Observer interface {
	Record(key string, seq uint64, size int, err error)
}

func (s *Scope) Record(key string, seq uint64, size int, err error) {
	if s.Memo != nil {
		s.Memo.Record(key, seq, size, err)
	}
}

type Port struct {
	*Scope
	Scan   func([]byte, []byte, func([]byte, []byte) bool) error
	Retire func(key, digest string) error
	Merges evolution.PublicationSource
}

func Open(db any, scope string) *Port {
	if p, ok := db.(Provider); ok {
		return p.ArchiveMaintenance(Access{}, scope)
	}
	return nil
}
