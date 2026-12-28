package kairosflux

import (
	"github.com/ChronoBrew/KairosFlux/internal/maintenance"
	"github.com/ChronoBrew/KairosFlux/internal/pagepool"
)

func (e *Engine) ArchiveMaintenance(access maintenance.Access, scope string) *maintenance.Port {
	p := e.temporal.ArchiveMaintenance(access, scope)
	if p != nil {
		p.Pages = pagepool.Handle{Pool: e.pages, Scope: scope}
	}
	return p
}

// SemanticBufferStats reports engine-wide page charges and cumulative activity.
type SemanticBufferStats = pagepool.Stats

func (e *Engine) SemanticBufferStats() SemanticBufferStats { return e.pages.Stats() }
