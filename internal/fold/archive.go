package fold

import (
	"context"
	"encoding/hex"

	"github.com/ChronoBrew/KairosFlux/internal/immutable"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

const FanIn = 16

// Run binds ordered leaves to the independently predicted composite digest.
type Run struct {
	Leaves []string
	Root   string
}

type RestoreStats struct {
	LeafReads, DerivedHits int
}

func Save(ctx context.Context, a immutable.Archive, leaves []Table, expected Table) (Run, error) {
	if len(leaves) == 0 || len(leaves) > FanIn {
		return Run{}, ErrInvalid
	}
	var r Run
	raw := make([][]byte, len(leaves))
	for i, leaf := range leaves {
		data, err := leaf.Encode()
		if err != nil {
			return Run{}, err
		}
		raw[i] = data
		r.Leaves = append(r.Leaves, temporal.HashPayload(data))
	}
	data, err := expected.Encode()
	if err != nil {
		return Run{}, err
	}
	r.Root = temporal.HashPayload(data)
	series := Series(r.Leaves)
	for i, b := range raw {
		if err := ctx.Err(); err != nil {
			return Run{}, err
		}
		if err := immutable.Put(a, Key(series, i, len(raw)), r.Leaves[i], b, "fold"); err != nil {
			return Run{}, err
		}
	}
	return r, nil
}

type derivedReader interface{ Derived([32]byte) ([]byte, bool) }

func (r Run) Load(ctx context.Context, a immutable.Reader, stats *RestoreStats) (Table, error) {
	var t Table
	if len(r.Leaves) < 1 || len(r.Leaves) > FanIn || len(r.Root) != 64 {
		return t, ErrInvalid
	}
	root, err := hex.DecodeString(r.Root)
	if err != nil {
		return t, ErrInvalid
	}
	if cache, ok := a.(derivedReader); ok && len(r.Leaves) > 1 {
		if b, hit := cache.Derived([32]byte(root)); hit && temporal.HashPayload(b) == r.Root {
			if table, err := Decode(b); err == nil {
				stats.DerivedHits++
				return table, nil
			}
		}
	}
	series := Series(r.Leaves)
	for i, h := range r.Leaves {
		if err := ctx.Err(); err != nil {
			return t, err
		}
		raw, err := immutable.Read(a, Key(series, i, len(r.Leaves)), 1, h)
		if err != nil {
			return t, err
		}
		stats.LeafReads++
		leaf, err := Decode(raw)
		if err != nil {
			return t, err
		}
		if i == 0 {
			t = leaf
		} else {
			t, err = t.Then(leaf)
			if err != nil {
				return t, err
			}
		}
	}
	data, err := t.Encode()
	if err != nil || temporal.HashPayload(data) != r.Root {
		return t, ErrInvalid
	}
	return t, nil
}
