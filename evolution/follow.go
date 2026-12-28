package evolution

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"unicode/utf8"

	"github.com/ChronoBrew/KairosFlux/evidence"
	"github.com/ChronoBrew/KairosFlux/internal/immutable"
	"github.com/ChronoBrew/KairosFlux/internal/temporal"
)

// Input authorizes one version stream within a named, partial evidence cut.
// No implicit discovery of other keys or promotion to complete coverage.
type Input struct {
	Source, Key string
	Store       Source
}

// Keep only the verified pin across subsequent reader calls. Adapters
// may reuse the buffer returned by CurrentVersion.
func (in Input) head(previous evidence.Ref) (evidence.Ref, error) {
	v, found, err := in.Store.CurrentVersion(in.Key)
	if err != nil {
		return evidence.Ref{}, err
	}
	if !found && previous.Seq == 0 {
		return evidence.Ref{}, nil
	}
	if !found || v.LogicalKey != in.Key || v.Seq == 0 || v.Seq < previous.Seq {
		return evidence.Ref{}, evidence.ErrEvidence
	}
	pin := evidence.Pin(in.Key, v.Seq, v.Payload)
	if pin.PayloadHash != v.PersistedHash || pin.Seq == previous.Seq && pin.PayloadHash != previous.PayloadHash {
		return evidence.Ref{}, evidence.ErrEvidence
	}
	return pin, nil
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
		if !ok || view.Complete() || in.Store == nil || in.Key == "" || !utf8.ValidString(in.Key) || seen[id] {
			return evidence.ErrInvalid
		}
		seen[id] = true
		keys[i] = Key{Store: in.Store, Name: in.Key}
		if pin, ok := view.Lookup(in.Key); ok {
			if _, err := immutable.ReadView(in.Store, in.Key, pin.Seq, pin.PayloadHash); err != nil {
				return err
			}
			if _, err := in.head(pin); err != nil {
				return err
			}
		}
	}
	if err := publish(ctx, start); err != nil {
		return err
	}
	current := start
	return Observe(ctx, keys, func(ctx context.Context, i int) error {
		in := inputs[i]
		pin, _ := current.Sources()[in.Source].Lookup(in.Key)
		head, err := in.head(pin)
		if err != nil {
			return err
		}
		return replay(ctx, current, archive, in, pin, head, func(ctx context.Context, next *evidence.Snapshot) error {
			if err := publish(ctx, next); err != nil {
				return err
			}
			current = next
			return nil
		})
	})
}

// CatchUp replays a dynamically discovered stream through an indexed pin,
// never through a later live head. A pin is a boundary, not authority to
// read uncommitted versions. Retain the last accepted snapshot for retries.
func CatchUp(ctx context.Context, current *evidence.Snapshot, archive evidence.Archive, in Input, through evidence.Ref, publish func(context.Context, *evidence.Snapshot) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if current == nil || archive == nil || in.Store == nil || publish == nil || through.Seq == 0 || through.Source != in.Source || through.Key != in.Key {
		return evidence.ErrInvalid
	}
	view, ok := current.Sources()[in.Source]
	if !ok || view.Complete() {
		return evidence.ErrInvalid
	}
	pin, exists := view.Lookup(in.Key)
	if exists {
		if pin.Seq > through.Seq || pin.Seq == through.Seq && pin != through {
			return evidence.ErrEvidence
		}
		if _, err := immutable.ReadView(in.Store, in.Key, pin.Seq, pin.PayloadHash); err != nil {
			return err
		}
	}
	head, err := in.head(pin)
	if err != nil {
		return err
	}
	if head.Seq < through.Seq || head.Seq == through.Seq && head.PayloadHash != through.PayloadHash {
		return evidence.ErrEvidence
	}
	return replay(ctx, current, archive, in, pin, through, publish)
}

func replay(ctx context.Context, current *evidence.Snapshot, archive evidence.Archive, in Input, pin, head evidence.Ref, publish func(context.Context, *evidence.Snapshot) error) error {
	for pin.Seq < head.Seq {
		if err := ctx.Err(); err != nil {
			return err
		}
		seq := pin.Seq + 1
		pin = head
		if seq != head.Seq {
			v, ok, err := in.Store.GetVersion(in.Key, seq)
			if err != nil {
				return err
			}
			pin = evidence.Pin(in.Key, seq, v.Payload)
			if !ok || v.LogicalKey != in.Key || v.Seq != seq || v.PersistedHash != pin.PayloadHash {
				return fmt.Errorf("%w: %s version %d", evidence.ErrEvidence, in.Source, seq)
			}
		}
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
