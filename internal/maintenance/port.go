// Package maintenance connects archive owners to a local engine. The access
// argument keeps raw retirement out of the public database API.
package maintenance

import (
	"sync"

	"github.com/ChronoBrew/KairosFlux/evolution"
)

type Access struct{}
type Provider interface{ ArchiveMaintenance(Access, string) *Port }
type Port struct {
	Gate   *sync.RWMutex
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
