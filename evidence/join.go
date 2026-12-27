package evidence

import "context"

// Join archives the union of already verified, disjoint source cuts. All
// inputs must cover the same declared scope. Positions remain independent:
// the result does not assert a simultaneous transaction across sources.
// Neither live sources nor the original archives need to be online.
func Join(ctx context.Context, dst Archive, snapshots ...*Snapshot) (*Snapshot, error) {
	if len(snapshots) == 0 || snapshots[0] == nil {
		return nil, ErrInvalid
	}
	scope := snapshots[0].Scope()
	var sources []Source
	for _, s := range snapshots {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if s == nil || s.id == "" || s.Scope() != scope {
			return nil, ErrInvalid
		}
		for _, cut := range s.m.Cuts {
			sources = append(sources, Source{Cut: cut, Reader: pinnedReader{SourceView{cut}, s.blocks}})
		}
	}
	// Capture validates source uniqueness before writing any blocks and
	// produces the same canonical manifest as a direct multi-source capture.
	return Capture(ctx, dst, scope, sources...)
}

// Only Capture sees these borrowed bytes. Its immutable reader verifies the
// digest and takes a private copy before passing data to the destination.
type pinnedReader struct {
	view   SourceView
	blocks map[string][]byte
}

func (p pinnedReader) GetVersion(key string, seq uint64) (Version, bool, error) {
	r, ok := p.view.Lookup(key)
	if !ok || r.Seq != seq {
		return Version{}, false, nil
	}
	payload, ok := p.blocks[r.PayloadHash]
	return Version{LogicalKey: key, Seq: seq, Payload: payload, PersistedHash: r.PayloadHash}, ok, nil
}
