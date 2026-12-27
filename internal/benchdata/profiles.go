// Package benchdata shares deterministic storage fixtures between benchmarks.
package benchdata

import (
	"fmt"

	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"github.com/ChronoBrew/KairosFlux/storage"
)

// Profiles writes one published version per key, directly to sorted tables.
// The seven-digit keys are ordered for fixtures up to ten million records.
func Profiles(opts storage.Options, count int) ([]*storage.SSTableMeta, error) {
	if count < 1 || count > 10_000_000 {
		return nil, fmt.Errorf("unsupported profile count %d", count)
	}
	const batch = 16384
	tables := storage.NewSSTable(opts)
	for start := 0; start < count; start += batch {
		rows := make([]storage.LogEntry, 0, 2*batch)
		for i := start; i < min(start+batch, count); i++ {
			k := fmt.Sprintf("profile/%07d", i)
			body := []byte(fmt.Sprintf(`{"owner":"M%d","region":"east"}`, i))
			hash := temporal.HashPayload(body)
			rows = append(rows,
				storage.LogEntry{
					Key:   []byte(temporal.CurrentStorageKey(k)),
					Value: temporal.EncodeCurrentValue(temporal.CurrentValue{Seq: 1, PayloadHash: hash}),
				},
				storage.LogEntry{
					Key:   []byte(temporal.VersionStorageKey(k, 1)),
					Value: temporal.EncodeVersionRecord(temporal.Version{Payload: body, PersistedHash: hash}),
				},
			)
		}
		if err := tables.WriteToSSTable(rows); err != nil {
			return nil, err
		}
	}
	return tables.Metas(), nil
}
