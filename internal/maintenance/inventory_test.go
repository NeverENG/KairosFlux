package maintenance

import (
	"errors"
	"testing"

	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

func TestInventoryRequiresCompleteTargets(t *testing.T) {
	const key = "scope:blocks:a"
	payload := []byte("leaf")
	hash := temporal.HashPayload(payload)
	head := temporal.EncodeCurrentValue(temporal.CurrentValue{Seq: 1, PayloadHash: hash})
	body := temporal.EncodeVersionRecord(temporal.Version{PersistedHash: hash, Payload: payload, Source: "survey", SchemaVer: 1})
	scanErr := errors.New("partial scan")
	for _, tc := range []struct {
		name             string
		pointer, version []byte
		scanErr, want    error
	}{
		{"complete", head, body, nil, nil},
		{"unpublished", nil, body, nil, nil},
		{"missing version", head, nil, nil, ErrInventory},
		{"invalid pointer", []byte{1}, body, nil, ErrInventory},
		{"bad digest", head, append(body, 0), nil, ErrInventory},
		{"lost tail", head, body, scanErr, scanErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := Port{Scan: func(_, _ []byte, visit func([]byte, []byte) bool) error {
				if tc.pointer != nil && !visit([]byte(temporal.CurrentStorageKey(key)), tc.pointer) {
					return nil
				}
				if tc.version != nil {
					visit([]byte(temporal.VersionStorageKey(key, 1)), tc.version)
				}
				return tc.scanErr
			}}
			err := p.Walk(t.Context(), "scope:", "blocks:", func(k string, n uint64, v temporal.Version, cur uint64) error {
				if k != "blocks:a" || n != 1 || v.PersistedHash != hash || (cur == 0) != (tc.pointer == nil) {
					t.Fatal(k, n, cur)
				}
				return nil
			})
			if !errors.Is(err, tc.want) {
				t.Fatal(err)
			}
		})
	}
}
