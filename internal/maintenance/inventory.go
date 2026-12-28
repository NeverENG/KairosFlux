package maintenance

import (
	"context"
	"errors"
	"strings"

	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

var ErrInventory = errors.New("maintenance: inconsistent archive inventory")

// Walk visits borrowed version records under a reserved prefix. Each logical
// address must have a fixed width. A zero current sequence denotes an orphan.
// The current pointer sorts before its versions. Validate every published
// target before returning any deletion plan. No nested reads inside Scan.
func (p *Port) Walk(ctx context.Context, scope, prefix string, visit func(string, uint64, temporal.Version, uint64) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	start := scope + prefix
	var key string
	var cur temporal.CurrentValue
	var pending bool
	var failure error
	err := p.Scan([]byte(start), []byte(start+"\xff"), func(k, raw []byte) bool {
		if failure = ctx.Err(); failure != nil {
			return false
		}
		failure = ErrInventory
		physical := strings.TrimPrefix(string(k), scope)
		if !strings.HasPrefix(physical, prefix) {
			return false
		}
		if temporal.IsCurrentStorageKey(physical) {
			if pending {
				return false
			}
			pointer, ok := temporal.DecodeCheckedCurrent(raw)
			if !ok {
				return false
			}
			key = strings.TrimSuffix(physical, temporal.CurrentStorageKey(""))
			cur = pointer
			pending = true
			failure = nil
			return true
		}
		logical, n, ok := temporal.ParseVersionStorageKey(physical)
		if !ok || n == 0 {
			return false
		}
		if key != logical {
			if pending {
				return false
			}
			key, cur = logical, temporal.CurrentValue{}
		}
		v, ok := temporal.DecodeCheckedVersion(raw)
		if !ok || v.PersistedHash == "" {
			return false
		}
		if n == cur.Seq {
			if cur.PayloadHash != v.PersistedHash {
				return false
			}
			pending = false
		}
		failure = visit(logical, n, v, cur.Seq)
		return failure == nil
	})
	if err != nil {
		return err
	}
	if failure != nil {
		return failure
	}
	if pending {
		return ErrInventory
	}
	return ctx.Err()
}
