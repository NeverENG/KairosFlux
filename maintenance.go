package kairosflux

import "github.com/ChronoBrew/KairosFlux/internal/maintenance"

func (e *Engine) ArchiveMaintenance(access maintenance.Access, scope string) *maintenance.Port {
	return e.temporal.ArchiveMaintenance(access, scope)
}
