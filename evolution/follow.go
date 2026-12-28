package evolution

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
	"slices"

	"github.com/ChronoBrew/KairosFlux/evidence"
)

// Input authorizes one version stream within a named, partial evidence cut.
// No implicit discovery of other keys or promotion to complete coverage.
type Input struct {
	Source, Key string
	Store       Source
}

// Follow validates the starting pins, then offers the starting snapshot and
// every committed successor, in order per key. On failure resume from the last
// snapshot durably accepted by publish. Independent sources have no global clock.
func Follow(ctx context.Context, start *evidence.Snapshot, archive evidence.Archive, inputs []Input, publish func(context.Context, *evidence.Snapshot) error) error {
	if start == nil || archive == nil || len(inputs) == 0 || publish == nil {
		return evidence.ErrInvalid
	}
	inputs = slices.Clone(inputs)
	views := start.Sources()
	keys := make([]Key, len(inputs))
	seen := make(map[[2]string]bool)
	for i, in := range inputs {
		if err := ctx.Err(); err != nil {
			return err
		}
		id := [2]string{in.Source, in.Key}
		view, ok := views[in.Source]
		if !ok || view.Complete() || in.Store == nil || in.Key == "" || seen[id] {
			return evidence.ErrInvalid
		}
		seen[id] = true
		keys[i] = Key{Store: in.Store, Name: in.Key}
		if pin, ok := view.Lookup(in.Key); ok {
			v, found, err := in.Store.GetVersion(in.Key, pin.Seq)
			if err != nil {
				return err
			}
			if !found || v.LogicalKey != in.Key || v.Seq != pin.Seq || v.PayloadHash() != pin.PayloadHash || v.PersistedHash != pin.PayloadHash {
				return evidence.ErrEvidence
			}
			head, found, err := in.Store.CurrentVersion(in.Key)
			if err != nil {
				return err
			}
			if !found || head.Seq < pin.Seq {
				return evidence.ErrEvidence
			}
		}
	}
	if err := publish(ctx, start); err != nil {
		return err
	}
	current := start
	return Observe(ctx, keys, func(ctx context.Context, i int) error {
		in := inputs[i]
		head, ok, err := in.Store.CurrentVersion(in.Key)
		if err != nil {
			return err
		}
		pin, _ := current.Sources()[in.Source].Lookup(in.Key)
		if !ok && pin.Seq == 0 {
			return nil
		}
		if !ok || head.LogicalKey != in.Key || head.Seq == 0 || head.Seq < pin.Seq || head.PersistedHash != head.PayloadHash() || head.Seq == pin.Seq && pin.PayloadHash != head.PersistedHash {
			return evidence.ErrEvidence
		}
		for pin.Seq < head.Seq {
			if err := ctx.Err(); err != nil {
				return err
			}
			seq := pin.Seq + 1
			v := head
			if seq != head.Seq {
				v, ok, err = in.Store.GetVersion(in.Key, seq)
				if err != nil {
					return err
				}
				if !ok || v.LogicalKey != in.Key || v.Seq != seq || v.PersistedHash != v.PayloadHash() {
					return fmt.Errorf("%w: %s version %d", evidence.ErrEvidence, in.Source, seq)
				}
			}
			pin = evidence.Pin(in.Key, seq, v.Payload)
			next, err := advance(ctx, current, archive, in, pin)
			if err != nil {
				return err
			}
			if err := publish(ctx, next); err != nil {
				return err
			}
			current = next
		}
		return nil
	})
}

func advance(ctx context.Context, s *evidence.Snapshot, a evidence.Archive, in Input, pin evidence.Ref) (*evidence.Snapshot, error) {
	cuts := s.Cuts()
	sources := make([]evidence.Source, len(cuts))
	for i, cut := range cuts {
		if cut.Name == in.Source {
			pin.Source = in.Source
			// Keep the cursor source-local, even when two sources share key names.
			data, _ := json.Marshal(struct {
				Parent   string
				Revision evidence.Ref
			}{cut.Position, pin})
			cut.Position = "revision/" + temporal.HashPayload(data)
			found := false
			for j, r := range cut.Refs {
				if r.Key == pin.Key {
					cut.Refs[j] = pin
					found = true
					break
				}
			}
			if !found {
				cut.Refs = append(cut.Refs, pin)
			}
			sources[i].Reader = in.Store
		}
		sources[i].Cut = cut
	}
	return s.Advance(ctx, a, sources...)
}
